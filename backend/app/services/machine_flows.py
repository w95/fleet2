"""Phases 2 and 3 shared by the request flows and the replenisher.

Every flow here starts from a claim its caller committed (phase 1) and passes
it on as a ``Claim``: a machine ID, the state the claim moved the machine to
and the generation that move produced. No ORM object crosses a phase.

* ``start_claimed``: a claimed ``starting`` machine is started and, once Fly
  reports it started, moved to the target state. Cold start for a session
  (``assigned``), warm-up and admin start (``hot``) all use it. Its phase 3,
  ``commit_started``, is also the outcome of a session's hot claim, once Fly
  reports the claimed machine started.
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

``start_claimed`` and ``stop_claimed`` serve API requests and workers alike.
They take an optional ``is_leader`` check that only worker code passes
(the replenisher's warm-up, the TTL enforcer's stops); requests pass
nothing and the flows behave exactly as without it. See
``app.workers.phases`` for what it does.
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
    LOST,
    UNKNOWN,
    Claim,
    FlyCallFailed,
    LeaderCheck,
    NotLeader,
    SessionFactory,
    claim_status,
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
    is_leader: LeaderCheck | None = None,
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
    returned, not raised: the claim was taken over. Raises ``NotLeader``,
    with the machine left ``starting``, when ``is_leader`` (workers only)
    answers False before the start or the wait.
    """
    if not await start_and_wait(session_factory, machine_svc, claim, is_leader=is_leader):
        return None
    return await commit_started(
        session_factory,
        claim,
        to_state,
        reason=reason,
        session_id=session_id,
        write_with=write_with,
    )


async def commit_started(
    session_factory: SessionFactory,
    claim: Claim,
    to_state: str,
    *,
    reason: str,
    session_id: str | None | Any = KEEP,
    write_with: Callable[[AsyncSession, TransitionResult], Awaitable[Any]] | None = None,
) -> Started:
    """Phase 3 for a claimed ``starting`` machine that Fly has reported
    started: one transaction takes the configuration row shared and reads
    the pause flag under it, moves the machine ``starting → to_state``
    guarded on the claim's generation (``session_id`` written in the same
    guarded write), then runs ``write_with(db, result)`` if the move applied.

    A refused move is returned, not raised: the claim was taken over.
    Raises ``PoolPaused`` when the pool is paused; anything ``write_with``
    raises rolls the whole transaction back and propagates."""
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
# Fly reported the machine stopped, but phase 3 was cut off or failed, and
# may or may not have committed: the row is cold or still stopping.
UNCONFIRMED = "unconfirmed"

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
    is_leader: LeaderCheck | None = None,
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

    ``is_leader`` is given only by a worker (the TTL enforcer), never by a
    request. When it answers False before a cordon, a stop or a poll read,
    nothing more is sent or read, phase 3 is not run, and the outcome is
    ``STOPPING``: the row stays ``stopping`` for whoever leads next.
    """
    if poll_seconds is None:
        # Read at call time, not at import, so it can be patched.
        poll_seconds = phases.STOP_POLL_SECONDS
    if deadline is None:
        deadline = release_deadline()
    try:
        return await _stop_claimed(
            session_factory, machine_svc, claim, reason, poll_seconds, deadline, is_leader
        )
    except NotLeader:
        logger.info(
            f"Machine {claim.machine_id}: not the worker leader; nothing more "
            f"sent, and it stays stopping until the leader's dead watcher "
            f"reconciles it"
        )
        return STOPPING
    except Exception as e:
        logger.error(
            f"Stopping machine {claim.machine_id} failed: {e!r}; it stays "
            f"stopping until the dead watcher reconciles it"
        )
        return STOPPING


async def _stop_claimed(
    session_factory, machine_svc, claim, reason, poll_seconds, deadline, is_leader
) -> str:
    machine_id = claim.machine_id
    loop = asyncio.get_running_loop()
    try:
        async with asyncio.timeout_at(deadline - _PHASE3_RESERVE_SECONDS):
            seen = await _stop_phase_two(
                session_factory, machine_svc, claim, poll_seconds, is_leader
            )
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
    except Exception as e:
        # Cut off by the limit, or a database error: either may have come
        # after the commit landed, so the outcome is not known.
        logger.warning(
            f"Machine {machine_id} stopped, but marking it cold did not finish "
            f"({e!r}); it is cold if that commit landed, else stopping until "
            f"the dead watcher reconciles it"
        )
        return UNCONFIRMED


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


async def _stop_phase_two(
    session_factory, machine_svc, claim, poll_seconds, is_leader
) -> str:
    """Cordon, stop, poll. Returns ``STOPPED`` (the poll's outcome) when Fly
    reported the machine stopped, else ``STOPPING`` or ``TAKEN_OVER``.
    ``NotLeader`` propagates: it is not a failed cordon, so no stop
    follows it."""
    machine_id = claim.machine_id
    try:
        if not await claimed_call(
            session_factory,
            claim,
            lambda: machine_svc.cordon(machine_id),
            is_leader=is_leader,
        ):
            logger.warning(f"Machine {machine_id} was taken over before the cordon; nothing sent")
            return TAKEN_OVER
    except FlyCallFailed as e:
        # Best effort (see stop_claimed): the stop still follows.
        logger.warning(f"Failed to cordon machine {machine_id}: {e}; stopping it anyway")

    try:
        if not await claimed_call(
            session_factory,
            claim,
            lambda: machine_svc.stop_machine(machine_id),
            is_leader=is_leader,
        ):
            logger.warning(f"Machine {machine_id} was taken over before the stop; not stopping it")
            return TAKEN_OVER
    except FlyCallFailed as e:
        logger.error(
            f"Failed to stop machine {machine_id}: {e}; it stays stopping "
            f"until the dead watcher reconciles it"
        )
        return STOPPING

    seen = await poll_until_stopped(
        machine_svc, machine_id, poll_seconds, is_leader=is_leader
    )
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
    ``claim_status``: a claim a read shows taken over is ``TAKEN_OVER``;
    otherwise (no time left, or the claim could not be read) the uncordon
    was not sent and the outcome is ``NOT_ROUTABLE``, as it is for an
    uncordon that failed every attempt or a re-check that could not be made.

    The metadata writes after it are best effort: each is re-checked, a
    failure, a lapsed time budget or an unreadable claim is logged and ends
    them, but a claim a read shows taken over at any point, including a
    final check after the last write, makes the result ``TAKEN_OVER``: the
    session has been ended by whoever took the machine, and nothing more is
    sent to it. A claim that cannot be read is never taken for lost. Never
    raises an ``Exception``: the session is already committed.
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
            # The re-check may have read the row before it failed.
            return TAKEN_OVER if phases.seen_lost(claim) else NOT_ROUTABLE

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
            # The re-check may have read the row before it failed: a takeover
            # it read stands, whatever went wrong afterwards.
            return TAKEN_OVER if phases.seen_lost(claim) else READY
    # Confirm the assignment survived the writes before the session is
    # handed out. Only a read that shows it lost fails the allocation: the
    # uncordon succeeded, so an assignment that cannot be read is
    # unconfirmed, not lost, and the session is handed out with a warning.
    status = LOST if phases.seen_lost(claim) else await claim_status(session_factory, claim)
    if status == LOST:
        logger.warning(f"Machine {claim.machine_id} was taken over during registration")
        return TAKEN_OVER
    if status == UNKNOWN:
        logger.warning(
            f"Could not confirm machine {claim.machine_id} after registration; "
            f"its uncordon succeeded, so session {session_id} is handed out"
        )
    return READY


async def _refused(session_factory, claim, name, if_not_lost: str) -> str:
    """A re-check before ``name`` refused, so nothing was sent. ``TAKEN_OVER``
    if a read shows the claim lost: the refusing re-check's own read
    (``phases.seen_lost``), or else a fresh one. Otherwise (its time budget ran out,
    or the claim could not be read) the outcome is ``if_not_lost``: before
    the uncordon that is ``NOT_ROUTABLE``, since the machine was not made
    routable; before a metadata write, after the uncordon succeeded, it is
    ``READY``."""
    # The re-check that refused may itself have read the row and found the
    # claim gone. That evidence stands whatever the read below manages: a
    # failed diagnostic read must not turn a proven takeover into "unknown".
    status = LOST if phases.seen_lost(claim) else await claim_status(session_factory, claim)
    if status == LOST:
        logger.warning(
            f"Machine {claim.machine_id} was taken over before {name}; "
            f"nothing more is sent to it"
        )
        return TAKEN_OVER
    logger.info(
        f"Machine {claim.machine_id}: re-check refused before {name} and the "
        f"claim is {status}; nothing sent"
    )
    return if_not_lost
