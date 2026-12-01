"""Phases 2 and 3 shared by the request flows and the replenisher.

Every flow here starts from a claim its caller committed (phase 1) and passes
it on as a ``Claim``: a machine ID, the state the claim moved the machine to
and the generation that move produced. No ORM object crosses a phase.

* ``start_claimed``: a claimed ``starting`` machine is started and, once Fly
  reports it started, moved to the target state. Cold start for a session
  (``assigned``), warm-up and admin start (``hot``) all use it.
* ``stop_claimed``: a claimed ``stopping`` machine is cordoned, stopped with
  the kill timeout and polled until Fly reports it stopped, then moved to
  ``cold``. Release (user, TTL, admin) and admin stop use it.
* ``register_traffic``: uncordon and session metadata for a machine just
  assigned to a session, best effort.

Rules they follow (see also ``app.workers.phases``):

* No transaction and no pooled connection is held during a Fly call. Each
  phase-3 write is its own short transaction, guarded on the claim's state
  and generation, with bounded lock waits.
* The claim is re-checked immediately before every Fly mutation, and a flow
  with several mutations re-checks before each. A claim that no longer holds
  stops the flow: nothing after it is sent.
* Any failure in the Fly phase leaves the row in its in-flight state, with
  no compensating write. The dead watcher decides past the deadline.
* ``cold`` is written only when Fly reports ``stopped``; an unreadable answer
  is not a stop.
* A request Fly has already accepted cannot be recalled. A call sent just
  before a takeover still takes effect; the window is the gap between the
  re-check and Fly acting on the request.
"""

import logging
from collections.abc import Awaitable, Callable
from typing import Any, NamedTuple

from sqlalchemy.ext.asyncio import AsyncSession

from app.db import states
from app.db.operations import (
    KEEP,
    TransitionResult,
    allocation_paused,
    set_lock_timeout,
    transition_machine,
)
from app.services.machine_service import MachineService
from app.services.proxy_service import ProxyService
from app.workers import phases
from app.workers.phases import (
    STOPPED,
    Claim,
    FlyCallFailed,
    SessionFactory,
    claimed_call,
    poll_until_stopped,
    start_and_wait,
)

logger = logging.getLogger(__name__)


class PoolPaused(RuntimeError):
    """The pool is paused (pool stop): nothing is allocated. Read under the
    shared lock on the ``pool_config`` row."""

    def __init__(self) -> None:
        super().__init__("The pool is paused; no sessions or machines are allocated")


# --- Start ---


class Started(NamedTuple):
    """Phase 3 of a start. ``result.applied`` says whether the machine moved
    to the target state; ``written`` is what ``write_with`` returned."""

    result: TransitionResult
    written: Any = None


async def start_claimed(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    claim: Claim,
    to_state: str,
    *,
    reason: str,
    session_id: str | None | Any = KEEP,
    write_with: Callable[[AsyncSession, TransitionResult], Awaitable[Any]] | None = None,
) -> Started | None:
    """Start a machine the caller claimed (``cold → starting``, committed)
    and move it to ``to_state``.

    Phase 2 is ``phases.start_and_wait``: the start, re-checked, then the
    wait, all ending before the claim's deadline. Phase 3 is one transaction:
    the shared lock on the configuration row and the pause flag under it,
    then ``starting → to_state`` guarded on the claim's generation, with
    ``session_id`` written in the same guarded write, then ``write_with(db,
    result)`` if the move applied. A new session row ``write_with`` inserts
    locks no existing row, so the lock order (configuration, session,
    machine) holds.

    Returns None when nothing was sent because the claim no longer held.
    Raises ``FlyCallFailed`` when the start or the wait failed: the machine
    stays ``starting``. Raises ``PoolPaused`` when the pool was paused by
    phase 3 (pool stop has then queued the machine). A refused move is
    returned, not raised: the claim was taken over.
    """
    if not await start_and_wait(session_factory, machine_svc, claim):
        return None
    async with session_factory() as db:
        await set_lock_timeout(db)
        if await allocation_paused(db):
            await db.rollback()
            raise PoolPaused()
        result = await transition_machine(
            db,
            claim.machine_id,
            to_state,
            {states.STARTING},
            expected_generation=claim.generation,
            reason=reason,
            session_id=session_id,
        )
        if not result.applied:
            # Ends the transaction at once: a refused guard can still hold
            # the row lock it waited for.
            await db.rollback()
            return Started(result)
        written = await write_with(db, result) if write_with is not None else None
        await db.commit()
    return Started(result, written)


# --- Stop ---

# Outcomes of ``stop_claimed``.
COLD = "cold"  # Fly reported the machine stopped and the row is now cold
STOPPING = "stopping"  # left stopping: the stop failed or was not confirmed in time
TAKEN_OVER = "taken_over"  # the claim no longer held; nothing more was sent


async def stop_claimed(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    claim: Claim,
    *,
    reason: str,
    poll_seconds: float | None = None,
) -> str:
    """Phases 2 and 3 of a release or an admin stop, for a claim in
    ``stopping``.

    Phase 2: cordon, then stop with the kill timeout, each re-checked
    immediately before it is sent. Then read the machine until Fly reports
    it stopped, for at most ``poll_seconds`` (``phases.STOP_POLL_SECONDS`` by
    default). The mutations are sent while the
    claim is young; the poll is a read and may outlast the claim's deadline.

    Phase 3: ``stopping → cold``, guarded on the claim's generation, only when
    Fly reported ``stopped``. If the dead watcher took the row over meanwhile
    the move is refused; that is a normal outcome.

    A failed cordon is logged and the stop is still sent: the session has
    already ended, and the stop is what severs every connection. A failed or
    unconfirmed stop leaves the row ``stopping`` for the dead watcher.

    Never raises an ``Exception``: phase 1 has already committed (the
    session is ended), so a database error in a re-check or in phase 3 is
    logged and the row is left ``stopping``. A re-check that cannot be made
    sends nothing.
    """
    if poll_seconds is None:
        # Read at call time, not at import, so it can be patched.
        poll_seconds = phases.STOP_POLL_SECONDS
    try:
        return await _stop_claimed(session_factory, machine_svc, claim, reason, poll_seconds)
    except Exception as e:
        logger.error(
            f"Stopping machine {claim.machine_id} failed: {e!r}; it stays "
            f"stopping until the dead watcher reconciles it"
        )
        return STOPPING


async def _stop_claimed(session_factory, machine_svc, claim, reason, poll_seconds) -> str:
    machine_id = claim.machine_id
    try:
        if not await claimed_call(
            session_factory, claim, lambda: machine_svc.cordon(machine_id)
        ):
            logger.warning(f"Machine {machine_id} was taken over before the cordon; nothing sent")
            return TAKEN_OVER
    except FlyCallFailed as e:
        logger.warning(f"Failed to cordon machine {machine_id}: {e}; stopping it anyway")

    try:
        if not await claimed_call(
            session_factory, claim, lambda: machine_svc.stop_machine(machine_id)
        ):
            logger.warning(f"Machine {machine_id} was taken over before the stop; not stopping it")
            return TAKEN_OVER
    except FlyCallFailed as e:
        logger.error(
            f"Failed to stop machine {machine_id}: {e}; it stays stopping "
            f"until the dead watcher reconciles it"
        )
        return STOPPING

    seen = await poll_until_stopped(machine_svc, machine_id, poll_seconds)
    if seen.outcome != STOPPED:
        # Not confirmed in time, or gone from Fly: either way not a stop.
        logger.warning(
            f"Machine {machine_id}: stop not confirmed ({seen.outcome}, Fly "
            f"last said {seen.last_seen}); it stays stopping until the dead "
            f"watcher reconciles it"
        )
        return STOPPING

    async with session_factory() as db:
        await set_lock_timeout(db)
        result = await transition_machine(
            db,
            machine_id,
            states.COLD,
            {states.STOPPING},
            expected_generation=claim.generation,
            reason=reason,
        )
        if not result.applied:
            await db.rollback()
            logger.info(
                f"Machine {machine_id} stopped, but was taken over meanwhile "
                f"(now {result.from_state}); not marked cold"
            )
            return TAKEN_OVER
        await db.commit()
    return COLD


# --- Traffic ---


async def register_traffic(
    session_factory: SessionFactory,
    proxy_svc: ProxyService,
    claim: Claim,
    session_id: str,
) -> None:
    """Uncordon a machine just assigned to ``session_id`` and record the
    session in its metadata, best effort: a failed step is logged and the
    next is still tried. Each step is re-checked against the assignment's
    claim immediately before it is sent; once the claim no longer holds (the
    session was released, or pool stop queued the machine) nothing more is
    sent. Never raises an ``Exception``: the session is already committed."""
    for name, call in proxy_svc.registration_steps(claim.machine_id, session_id):
        try:
            if not await claimed_call(session_factory, claim, call):
                logger.info(
                    f"Machine {claim.machine_id} moved on before {name}; "
                    f"registration stopped"
                )
                return
        except FlyCallFailed as e:
            logger.warning(f"Failed to {name} machine {claim.machine_id}: {e}")
        except Exception as e:
            # The session is committed; a re-check that cannot be made sends
            # nothing more, and the request still succeeds.
            logger.warning(
                f"Could not re-check machine {claim.machine_id} before {name} "
                f"({e!r}); registration stopped"
            )
            return
