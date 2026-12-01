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
* ``register_traffic``: uncordon (required, retried) and session metadata
  (best effort) for a machine just assigned to a session.

Rules they follow (see also ``app.workers.phases``):

* No transaction and no pooled connection is held during a Fly call. Each
  phase-3 write is its own short transaction, guarded on the claim's state
  and generation, with bounded lock waits.
* The claim is re-checked immediately before every Fly mutation, and a flow
  with several mutations re-checks before each. A claim that no longer holds
  stops the flow: nothing after it is sent.
* Any failure in the Fly phase leaves the row in its in-flight state, with
  no compensating write. The dead watcher decides past the deadline. Two
  steps are best effort by design: a release's cordon (the stop still
  follows) and creation's wait for ``started`` (advisory; the stop is sent
  either way).
* ``cold`` is written only when Fly reports ``stopped``; an unreadable answer
  is not a stop.
* A request Fly has already accepted cannot be recalled. A call sent just
  before a takeover still takes effect; the window is the gap between the
  re-check and Fly acting on the request.
"""

import asyncio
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
    claim_holds,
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
STOPPING = "stopping"  # left stopping: the stop failed, was not confirmed, or time ran out
TAKEN_OVER = "taken_over"  # the claim no longer held; nothing more was sent

# The whole of a release after its phase 1 commit (phases 2 and 3) ends
# within this many seconds. Cordon (up to 10s at the HTTP client), stop (up
# to 30s) and the 30-second poll would otherwise add up past it.
RELEASE_LIMIT_SECONDS = 45

# Kept at the end of the limit for phase 3's write.
_PHASE3_RESERVE_SECONDS = 2.0


def release_deadline() -> float:
    """The event-loop instant by which a release whose phase 1 has just
    committed must have returned."""
    return asyncio.get_running_loop().time() + RELEASE_LIMIT_SECONDS


async def stop_claimed(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    claim: Claim,
    *,
    reason: str,
    poll_seconds: float | None = None,
    deadline: float | None = None,
) -> str:
    """Phases 2 and 3 of a release or an admin stop, for a claim in
    ``stopping``.

    Phase 2: cordon, then stop with the kill timeout, each re-checked
    immediately before it is sent. Then read the machine until Fly reports
    it stopped, for at most ``poll_seconds`` (``phases.STOP_POLL_SECONDS`` by
    default). The mutations are sent while the claim is young; the poll is a
    read and may outlast the claim's deadline.

    Phase 3: ``stopping → cold``, guarded on the claim's generation, only when
    Fly reported ``stopped``. If the dead watcher took the row over meanwhile
    the move is refused; that is a normal outcome.

    ``deadline`` (event-loop clock; ``release_deadline()`` by default) bounds
    phases 2 and 3 together: phase 2 is cut off ``_PHASE3_RESERVE_SECONDS``
    before it, and phase 3 (statements and commit, not only its lock wait)
    is cut off at it. When it is reached the row stays ``stopping`` for the
    dead watcher, or is ``cold`` if phase 3's commit landed first.

    Best effort, deliberately: a failed cordon is logged and the stop is
    still sent. The session has already ended, the proxy no longer resolves
    it, and the stop is what severs every connection. This is one of the two
    exceptions to "any failure in the Fly phase leaves the row in flight"
    (the other is creation's advisory wait for ``started``). A failed or
    unconfirmed stop leaves the row ``stopping`` for the dead watcher.

    Never raises an ``Exception``: phase 1 has already committed (the
    session is ended), so a database error in a re-check or in phase 3 is
    logged and the row is left ``stopping``. A re-check that cannot be made
    sends nothing.
    """
    if poll_seconds is None:
        # Read at call time, not at import, so it can be patched.
        poll_seconds = phases.STOP_POLL_SECONDS
    if deadline is None:
        deadline = release_deadline()
    try:
        return await _stop_claimed(
            session_factory, machine_svc, claim, reason, poll_seconds, deadline
        )
    except Exception as e:
        logger.error(
            f"Stopping machine {claim.machine_id} failed: {e!r}; it stays "
            f"stopping until the dead watcher reconciles it"
        )
        return STOPPING


async def _stop_claimed(
    session_factory, machine_svc, claim, reason, poll_seconds, deadline
) -> str:
    machine_id = claim.machine_id
    loop = asyncio.get_running_loop()
    try:
        async with asyncio.timeout_at(deadline - _PHASE3_RESERVE_SECONDS):
            seen = await _stop_phase_two(session_factory, machine_svc, claim, poll_seconds)
    except TimeoutError:
        logger.warning(
            f"Machine {machine_id}: the release's {RELEASE_LIMIT_SECONDS}s limit "
            f"was reached; it stays stopping until the dead watcher reconciles it"
        )
        return STOPPING
    if seen != STOPPED:
        return seen

    left = deadline - loop.time()
    if left <= 0.2:
        logger.warning(
            f"Machine {machine_id} stopped, but no time is left to mark it cold; "
            f"the dead watcher will"
        )
        return STOPPING
    # Phase 3 runs under what is left of the same limit: a slow statement or
    # commit is cut off too, not only a lock wait. Cut off mid-way it may or
    # may not have committed; either way the row is cold or still stopping
    # (the dead watcher finishes it), and the session's context manager
    # rolls back and closes the transaction (SQLAlchemy completes the close
    # even when the task is cancelled). No compensating write.
    try:
        async with asyncio.timeout_at(deadline):
            return await _mark_cold(session_factory, claim, reason, left)
    except TimeoutError:
        logger.warning(
            f"Machine {machine_id} stopped, but marking it cold reached the "
            f"release's {RELEASE_LIMIT_SECONDS}s limit; it is cold if that "
            f"commit landed, else stopping until the dead watcher reconciles it"
        )
        return STOPPING


async def _mark_cold(session_factory, claim, reason, left) -> str:
    """Phase 3 of a stop: ``stopping → cold``, guarded on the claim."""
    machine_id = claim.machine_id
    async with session_factory() as db:
        # Never more than the usual lock timeout, nor than the time left.
        await set_lock_timeout(db, f"{int(min(left - 0.1, 5.0) * 1000)}ms")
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


async def _stop_phase_two(session_factory, machine_svc, claim, poll_seconds) -> str:
    """Cordon, stop, poll. Returns ``STOPPED`` (the poll's outcome) when Fly
    reported the machine stopped, else ``STOPPING`` or ``TAKEN_OVER``."""
    machine_id = claim.machine_id
    try:
        if not await claimed_call(
            session_factory, claim, lambda: machine_svc.cordon(machine_id)
        ):
            logger.warning(f"Machine {machine_id} was taken over before the cordon; nothing sent")
            return TAKEN_OVER
    except FlyCallFailed as e:
        # Best effort (see stop_claimed): the stop still follows.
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
    return STOPPED


# --- Traffic ---

# A cordoned machine is not routable, even for requests pinned to it by
# machine ID, and a machine reused after a release is cordoned. So the
# uncordon is retried this many times before the allocation is given up.
UNCORDON_ATTEMPTS = 3
UNCORDON_BACKOFF_SECONDS = 0.5


# Outcomes of ``register_traffic``.
READY = "ready"  # uncordoned, and the assignment still held at the end
NOT_ROUTABLE = "not_routable"  # the uncordon failed every attempt, or could not be re-checked
# TAKEN_OVER (above): the assignment was lost; whoever took the machine
# ended the session.


async def register_traffic(
    session_factory: SessionFactory,
    proxy_svc: ProxyService,
    claim: Claim,
    session_id: str,
) -> str:
    """Make a machine just assigned to ``session_id`` routable, then record
    the session in its metadata. Returns ``READY``, ``NOT_ROUTABLE`` or
    ``TAKEN_OVER``; only ``READY`` may be answered with the session.

    The uncordon is required: it is tried up to ``UNCORDON_ATTEMPTS`` times,
    each attempt re-checked against the assignment's claim (so it also stays
    inside the claim's deadline). A re-check that refuses is classified with
    ``claim_holds``: a claim taken over (state or generation changed) is
    ``TAKEN_OVER``; a claim that still holds but has no time left is
    ``NOT_ROUTABLE``, as are an uncordon that failed every attempt and a
    re-check that could not be made.

    The metadata writes after it are best effort: each is re-checked, a
    failure or a lapsed time budget is logged and ends them, but a claim
    found taken over at any point, including a final check after the last
    write, makes the result ``TAKEN_OVER``: the session has been ended by
    whoever took the machine, and nothing more is sent to it. Never raises
    an ``Exception``: the session is already committed.
    """
    (name, uncordon), *metadata = proxy_svc.registration_steps(
        claim.machine_id, session_id
    )
    for attempt in range(1, UNCORDON_ATTEMPTS + 1):
        try:
            if not await claimed_call(session_factory, claim, uncordon):
                return await _refused(session_factory, claim, name, NOT_ROUTABLE)
            break
        except FlyCallFailed as e:
            logger.warning(
                f"Failed to {name} machine {claim.machine_id} "
                f"(attempt {attempt} of {UNCORDON_ATTEMPTS}): {e}"
            )
            if attempt == UNCORDON_ATTEMPTS:
                return NOT_ROUTABLE
            await asyncio.sleep(UNCORDON_BACKOFF_SECONDS * attempt)
        except Exception as e:
            logger.warning(
                f"Could not re-check machine {claim.machine_id} before {name} "
                f"({e!r}); registration stopped"
            )
            return NOT_ROUTABLE

    for name, call in metadata:
        try:
            if not await claimed_call(session_factory, claim, call):
                return await _refused(session_factory, claim, name, READY)
        except FlyCallFailed as e:
            logger.warning(f"Failed to {name} machine {claim.machine_id}: {e}")
        except Exception as e:
            logger.warning(
                f"Could not re-check machine {claim.machine_id} before {name} "
                f"({e!r}); metadata skipped"
            )
            return READY
    # Confirm the assignment survived the writes before the session is
    # handed out.
    try:
        if not await claim_holds(session_factory, claim):
            logger.warning(
                f"Machine {claim.machine_id} was taken over during registration"
            )
            return TAKEN_OVER
    except Exception as e:
        logger.warning(
            f"Could not confirm machine {claim.machine_id} after registration ({e!r})"
        )
        return NOT_ROUTABLE
    return READY


async def _refused(session_factory, claim, name, if_still_held: str) -> str:
    """A re-check before ``name`` refused. ``TAKEN_OVER`` if the claim no
    longer holds; otherwise its time budget ran out, and the outcome is
    ``if_still_held``. A failed read counts as not routable."""
    try:
        held = await claim_holds(session_factory, claim)
    except Exception as e:
        logger.warning(f"Could not read machine {claim.machine_id} ({e!r})")
        return NOT_ROUTABLE
    if not held:
        logger.warning(
            f"Machine {claim.machine_id} was taken over before {name}; "
            f"nothing more is sent to it"
        )
        return TAKEN_OVER
    logger.info(
        f"Machine {claim.machine_id}: no time left in the assignment's window "
        f"before {name}"
    )
    return if_still_held
