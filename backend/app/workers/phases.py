"""Timing and Fly-call rules shared by every three-phase flow.

Three-phase operations commit a claim first (phase 1), make the Fly call with
no transaction open (phase 2), and commit the outcome guarded on the claim
(phase 3). ``fly_phase`` is phase 2 for the dead watcher and the destroy
processor. The dead watcher also reads machines from Fly to confirm what the
list says; ``confirm`` and ``run_bounded`` bound those reads.

The request flows and the replenisher (``app.services.machine_flows``) use
``claimed_call``, ``start_and_wait`` and ``poll_until_stopped``: the same
rules, with a failed Fly call raised as ``FlyCallFailed`` so it can be told
from a failed re-check, and with a compound phase (a start and its wait)
bounded as a whole by the claim's deadline.

What ``fly_phase`` guarantees, and what it cannot:

* Immediately before the Fly call it re-reads the row and calls Fly only if
  the row still has the state and generation the claim produced, and the
  claim is younger than ``DEADLINE_SECONDS``. Past that age the dead watcher
  may take the row over, so an aged claim sends nothing even if nobody has
  yet.
* The phase, re-check included, ends by ``FLY_PHASE_SECONDS`` after it
  starts and, for the call, by ``DEADLINE_MARGIN_SECONDS`` before the
  claim's deadline, whichever comes first. The claim's time left is counted
  from the start of the re-check, so a slow re-check shortens the call's
  budget instead of extending it. A claim is never still acting
  when the deadline lets someone else take the row over.
* It cannot recall a request Fly has already accepted, and Fly has no
  fencing: a call sent just before a takeover still takes effect. The
  window is the gap between the re-check and Fly acting on the request.

Worker leadership (``app.workers.leader``): every helper here that makes or
leads to a Fly call takes an optional ``is_leader`` check. Only worker code
supplies it; API requests never do, and with None nothing about a helper
changes. When it is given, the helper calls it immediately before each Fly
call it makes (in ``bounded_fly`` for calls under a claim, and in
``claim_window``, the one re-check, after its read) and raises
``NotLeader`` instead of calling Fly when it answers False. Nothing else is
written on the way out: rows are left as the flow left them, as for any
failure in a Fly phase.
"""

import asyncio
from contextvars import ContextVar
import logging
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import NamedTuple, Protocol, TypeVar

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.operations import (
    read_claim,
    read_machine_state,
    set_lock_timeout,
    set_statement_timeout,
)
from app.services.machine_service import MachineService

logger = logging.getLogger(__name__)

SessionFactory = Callable[[], AsyncSession]

T = TypeVar("T")

# How long a row may stay in an in-flight state before the dead watcher takes
# it over: a 30s start request and a 35s wait, plus margin.
DEADLINE_SECONDS = 90

# Upper bound on a Fly phase, re-check included.
FLY_PHASE_SECONDS = 30

# A Fly call must be over this long before its claim's deadline.
DEADLINE_MARGIN_SECONDS = 5

# Upper bound on one confirmation read, whatever the HTTP client allows.
CONFIRM_READ_SECONDS = 10

# Confirmation reads (and the repairs that follow them) run at most this many
# at a time, so one slow machine does not hold up the others.
CONFIRM_CONCURRENCY = 4

assert FLY_PHASE_SECONDS + DEADLINE_MARGIN_SECONDS < DEADLINE_SECONDS


# --- Worker leadership ---

# A local check of whether a worker cycle may go on (``LeaderLease.begin_cycle``
# returns one): no I/O, never raises.
LeaderCheck = Callable[[], bool]


class Leadership(Protocol):
    """What a worker loop asks at the top of each cycle (``LeaderLease``)."""

    def begin_cycle(self) -> LeaderCheck | None:
        """None when this process does not lead now. Otherwise the check
        for one cycle: True only while this process has led without a
        break since the cycle began."""


class NotLeader(Exception):
    """A worker step stopped because this process is not, or is no longer,
    the worker leader. Raised immediately before a Fly call, instead of
    making it. Says nothing about any machine: rows are left as the flow
    left them, and whoever leads next recovers in-flight ones."""

    def __init__(self) -> None:
        super().__init__("not the worker leader; nothing sent to Fly")


def require_leader(is_leader: LeaderCheck | None) -> None:
    """Raise ``NotLeader`` if ``is_leader`` is given and answers False. With
    None (every API request) it does nothing."""
    if is_leader is not None and not is_leader():
        raise NotLeader()


# The claims a re-check in this task has read and found gone or changed, as
# (machine ID, state, generation). ``claim_time_left`` answers None both for a
# claim that was taken over and for one that has merely run out of time; a
# caller that must tell the two apart asks ``seen_lost`` afterwards.
#
# A claim never comes back: every transition increments the generation, so a
# row once read with another state or generation can never again match this
# claim. An entry therefore stays true for as long as it is kept, and a
# positive reading is never undone by a later read that fails. Only the most
# recent few are kept: callers ask straight after the re-check, and a worker
# loop that runs for months must not accumulate them.
_SEEN_LOST_KEPT = 16
_seen_lost: ContextVar[tuple[tuple[str, str, int], ...]] = ContextVar(
    "claims_seen_lost", default=()
)


def seen_lost(claim: "Claim") -> bool:
    """Whether a re-check in this task read the row and found ``claim`` taken
    over: another state or generation, or no row at all. False says only
    that no such read was made here, not that the claim holds."""
    return (claim.machine_id, claim.state, claim.generation) in _seen_lost.get()


async def claim_time_left(
    session_factory: SessionFactory, machine_id: str, state: str, generation: int
) -> float | None:
    """Seconds until the claim reaches ``DEADLINE_SECONDS``, by the database
    clock, or None if the committed row no longer has ``state`` and
    ``generation`` or the claim is at or past its deadline. Read in its own
    short transaction, without locking.

    A read that shows the claim taken over is also recorded for
    ``seen_lost``."""
    async with session_factory() as db:
        found = await read_claim(db, machine_id)
        if found is None or (found[0], found[1]) != (state, generation):
            # Recorded as soon as it is read: ending the transaction can
            # still fail (a dropped connection), and that must not erase
            # what the read showed.
            lost = (machine_id, state, generation)
            kept = tuple(c for c in _seen_lost.get() if c != lost)
            _seen_lost.set((*kept, lost)[-_SEEN_LOST_KEPT:])
        await db.rollback()
    if found is None or (found[0], found[1]) != (state, generation):
        return None
    pool, found_generation, changed_at, now = found
    if changed_at is None:
        return None
    left = DEADLINE_SECONDS - (now - changed_at).total_seconds()
    return left if left > 0 else None


# Outcomes of ``claim_status``.
HOLDS = "holds"  # the row has the claim's state and generation
LOST = "lost"  # a read showed another state or generation, or no row
UNKNOWN = "unknown"  # the row could not be read: neither held nor lost

# Bounds on one ``claim_status`` read: in the database (statement and lock
# waits) and, around it, in the application.
CLAIM_READ_DB_TIMEOUT = "2s"
CLAIM_READ_SECONDS = 3.0


async def claim_status(session_factory: SessionFactory, claim: "Claim") -> str:
    """Whether the committed row still has the claim's state and generation,
    whatever its age: ``HOLDS``, ``LOST`` or ``UNKNOWN``. Tells a claim that
    was taken over from one whose time budget ran out, where
    ``claim_window`` returns None for both.

    Read in its own short transaction, without locking, bounded in the
    database (statement and lock timeouts, ``CLAIM_READ_DB_TIMEOUT``, so a
    table lock such as a migration's cannot hold it) and by
    ``CLAIM_READ_SECONDS`` around it. A read that fails or runs out is
    retried once; if it fails again the answer is ``UNKNOWN``. Only a read
    that shows another state or generation is ``LOST``: a caller must never
    take "could not read" for "taken over". Never raises an ``Exception``.
    """
    for attempt in (1, 2):
        read = False
        found = None
        try:
            async with asyncio.timeout(CLAIM_READ_SECONDS):
                async with session_factory() as db:
                    await set_statement_timeout(db, CLAIM_READ_DB_TIMEOUT)
                    await set_lock_timeout(db, CLAIM_READ_DB_TIMEOUT)
                    found = await read_machine_state(db, claim.machine_id)
                    # The answer is the read. Ending the transaction can
                    # still fail (a dropped connection), and that must not
                    # turn an answer already in hand into "unknown".
                    read = True
                    await db.rollback()
        except Exception as e:
            if read:
                logger.warning(
                    f"Read machine {claim.machine_id} but could not end the "
                    f"read's transaction: {e!r}"
                )
            else:
                logger.warning(
                    f"Could not read machine {claim.machine_id} to check its claim "
                    f"(attempt {attempt} of 2): {e!r}"
                )
                continue
        return HOLDS if found == (claim.state, claim.generation) else LOST
    return UNKNOWN


async def fly_phase(
    session_factory: SessionFactory,
    machine_id: str,
    state: str,
    generation: int,
    call: Callable[[], Awaitable[object]],
    *,
    is_leader: LeaderCheck | None = None,
) -> bool:
    """Re-check the claim, then make the Fly call within the bounds above.

    Returns False, without calling Fly, if the claim no longer holds or has
    too little time left; True once the call has returned. The call's own
    errors propagate, and running out of time raises ``TimeoutError``;
    either way the row is left as the claim left it. ``is_leader``: see the
    module docstring (``NotLeader``).

    Built on ``claimed_call``, so the dead watcher, the destroy processor and
    the request flows share one re-check (``claim_window``); only the way a
    failed call is reported differs.
    """
    try:
        return await claimed_call(
            session_factory,
            Claim(machine_id, state, generation),
            call,
            is_leader=is_leader,
        )
    except FlyCallFailed as e:
        # The watcher and the processor handle the call's own error.
        raise e.__cause__ from None


# --- Claimed Fly calls ---
#
# ``claim_window`` is the one re-check every Fly call under a claim goes
# through (``fly_phase`` included). ``claimed_call`` reports a failed Fly call
# as ``FlyCallFailed`` (move on, leave the row in flight), distinct from a
# failed re-check (a database error: abort); ``start_and_wait`` bounds a
# compound phase (a start and its wait) by the claim's deadline as a whole.

# Fly's start request and the wait that follows, as the HTTP client bounds
# them: a 30-second request, then a wait of up to 30 seconds that the client
# bounds at 35. Both must end ``DEADLINE_MARGIN_SECONDS`` before the claim's
# deadline, so 30 + 35 must fit in DEADLINE_SECONDS - DEADLINE_MARGIN_SECONDS.
START_REQUEST_SECONDS = 30
START_WAIT_SECONDS = 30
_WAIT_CLIENT_SLACK_SECONDS = 5

assert (
    START_REQUEST_SECONDS + START_WAIT_SECONDS + _WAIT_CLIENT_SLACK_SECONDS
    < DEADLINE_SECONDS - DEADLINE_MARGIN_SECONDS
)

# How long a release waits for Fly to report the machine stopped.
STOP_POLL_SECONDS = 30
STOP_POLL_INTERVAL_SECONDS = 1.0


@dataclass(frozen=True)
class Claim:
    """A committed claim on a machine: the in-flight (or assigned) state the
    claim moved it to and the generation that move produced. Phases pass
    this, never ORM objects."""

    machine_id: str
    state: str
    generation: int


class FlyCallFailed(Exception):
    """A Fly call made under a claim raised, answered something unusable, or
    ran out of its time. It says nothing about the machine: the row stays
    as the claim left it, and the dead watcher decides past the deadline."""


async def claim_window(
    session_factory: SessionFactory,
    claim: Claim,
    limit: float,
    *,
    is_leader: LeaderCheck | None = None,
) -> float | None:
    """Re-check ``claim`` and return the instant, on the event loop's clock,
    by which a Fly call started now must end: ``limit`` seconds from now, or
    ``DEADLINE_MARGIN_SECONDS`` before the claim's deadline, whichever comes
    first. None when the claim no longer holds or that instant has passed.

    The time is taken before the re-check, so a slow re-check shortens the
    window. The re-check itself is bounded by ``FLY_PHASE_SECONDS``; running
    out raises ``TimeoutError``. A database error propagates as it is: it is
    not a Fly failure.

    The one re-check for claimed mutations, so the worker leadership check
    lives here: with ``is_leader`` given, it is asked after the read (the
    read can be slow) and ``NotLeader`` is raised when it answers False.
    ``bounded_fly`` asks again immediately before each call it sends.
    """
    loop = asyncio.get_running_loop()
    started = loop.time()
    async with asyncio.timeout_at(started + FLY_PHASE_SECONDS):
        left = await claim_time_left(
            session_factory, claim.machine_id, claim.state, claim.generation
        )
    require_leader(is_leader)
    if left is None:
        return None
    end = min(started + limit, started + left - DEADLINE_MARGIN_SECONDS)
    return end if end > loop.time() else None


async def bounded_fly(
    end: float,
    call: Callable[[], Awaitable[T]],
    *,
    is_leader: LeaderCheck | None = None,
) -> T:
    """Run one Fly call until ``end`` (loop clock). Anything it raises, and
    running out of time, becomes ``FlyCallFailed``.

    With ``is_leader`` given, it is asked immediately before the call is
    sent; ``NotLeader`` is raised, and nothing sent, when it answers False.
    """
    require_leader(is_leader)
    try:
        async with asyncio.timeout_at(end):
            return await call()
    except Exception as e:
        raise FlyCallFailed(f"{e!r}") from e


async def claimed_call(
    session_factory: SessionFactory,
    claim: Claim,
    call: Callable[[], Awaitable[object]],
    *,
    limit: float | None = None,
    is_leader: LeaderCheck | None = None,
) -> bool:
    """Re-check ``claim`` immediately before one Fly mutation, then send it
    within ``claim_window``. Returns False, without calling Fly, when the
    claim no longer holds or has too little time left; True once the call
    has returned. The call failing raises ``FlyCallFailed``; ``is_leader``
    answering False raises ``NotLeader``, with nothing sent.

    A flow with several mutations calls this once per mutation, so each one
    is re-checked, and stops at the first False: the claim was taken over.
    """
    if limit is None:
        limit = FLY_PHASE_SECONDS  # read at call time, so it can be patched
    end = await claim_window(session_factory, claim, limit, is_leader=is_leader)
    if end is None:
        return False
    await bounded_fly(end, call, is_leader=is_leader)
    return True


async def start_and_wait(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    claim: Claim,
    *,
    is_leader: LeaderCheck | None = None,
) -> bool:
    """Phase 2 of a cold start or a warm-up: ask Fly to start the claimed
    machine, then wait until Fly reports it started.

    The start is re-checked like any mutation. The whole phase, re-check,
    start and wait together, ends ``DEADLINE_MARGIN_SECONDS`` before the
    claim's deadline: the instant is fixed at the re-check and bounds the
    wait too, so the total is enforced, not left to the per-call timeouts
    adding up. The wait asks Fly for no more than ``START_WAIT_SECONDS`` and
    no more than the time left allows.

    Returns False, with nothing sent, when the claim no longer holds. Raises
    ``FlyCallFailed`` when the start fails, the wait fails or ends without
    the machine started, or time runs out. With ``is_leader`` given, it is
    asked before the start and again before the wait; ``NotLeader`` is
    raised, with nothing more sent, when it answers False.
    """
    loop = asyncio.get_running_loop()
    end = await claim_window(session_factory, claim, DEADLINE_SECONDS, is_leader=is_leader)
    if end is None:
        return False
    await bounded_fly(
        min(end, loop.time() + START_REQUEST_SECONDS),
        lambda: machine_svc.start_machine(claim.machine_id),
        is_leader=is_leader,
    )
    left = end - loop.time()
    wait = min(START_WAIT_SECONDS, int(left) - _WAIT_CLIENT_SLACK_SECONDS)
    if wait < 1:
        raise FlyCallFailed("no time left in the claim to wait for the start")
    started = await bounded_fly(
        end,
        lambda: machine_svc.wait_for_state(claim.machine_id, "started", timeout=wait),
        is_leader=is_leader,
    )
    if not started:
        raise FlyCallFailed("Fly did not report the machine started in time")
    return True


# Outcomes of ``poll_until_stopped``.
STOPPED = "stopped"
GONE = "gone"
NOT_CONFIRMED = "not_confirmed"


class Polled(NamedTuple):
    """What ``poll_until_stopped`` saw: one of the outcomes above, and the
    last state Fly reported (``missing`` for a 404, ``unreadable`` when the
    last read failed, None when no read was made)."""

    outcome: str
    last_seen: str | None


async def poll_until_stopped(
    machine_svc: MachineService,
    machine_id: str,
    seconds: float,
    *,
    interval: float = STOP_POLL_INTERVAL_SECONDS,
    is_leader: LeaderCheck | None = None,
) -> Polled:
    """Read the machine from Fly until it reports ``stopped``, for at most
    ``seconds``. A read only: it changes nothing on Fly.

    The outcome is ``STOPPED`` when Fly says so, ``GONE`` on a 404 or a
    reported ``destroyed`` (nothing more to wait for), and ``NOT_CONFIRMED``
    when time runs out first. A read that fails or answers something
    unusable confirms nothing: polling goes on, and it is never taken for
    stopped. Each read is bounded by ``CONFIRM_READ_SECONDS`` and by the
    time left. With ``is_leader`` given, it is asked before each read;
    ``NotLeader`` is raised, and no more reads made, when it answers False.
    """
    loop = asyncio.get_running_loop()
    end = loop.time() + seconds
    last_seen: str | None = None
    while True:
        left = end - loop.time()
        if left <= 0:
            return Polled(NOT_CONFIRMED, last_seen)
        require_leader(is_leader)
        try:
            async with asyncio.timeout(min(CONFIRM_READ_SECONDS, left)):
                fresh = await machine_svc.find_machine(machine_id)
        except Exception as e:
            last_seen = "unreadable"
            logger.info(
                f"Machine {machine_id}: unreadable answer while waiting for "
                f"the stop ({e!r})"
            )
        else:
            if fresh is None:
                return Polled(GONE, "missing")
            last_seen = fresh.get("state")
            if last_seen == "destroyed":
                return Polled(GONE, last_seen)
            if last_seen == "stopped":
                return Polled(STOPPED, last_seen)
        left = end - loop.time()
        if left <= 0:
            return Polled(NOT_CONFIRMED, last_seen)
        await asyncio.sleep(min(interval, left))


async def confirm(
    machine_svc: MachineService,
    machine_id: str,
    *,
    is_leader: LeaderCheck | None = None,
) -> dict | None:
    """Read one machine from Fly, within ``CONFIRM_READ_SECONDS``. None means
    Fly answered 404. A failure, an unusable answer or running out of time
    raises; the caller then knows nothing about the machine. With
    ``is_leader`` given and answering False, raises ``NotLeader`` without
    reading."""
    require_leader(is_leader)
    async with asyncio.timeout(CONFIRM_READ_SECONDS):
        return await machine_svc.find_machine(machine_id)


async def run_bounded(
    jobs: Iterable[tuple[str, Callable[[], Awaitable[object]]]],
    limit: int | None = None,
) -> None:
    """Run ``(machine_id, job)`` pairs at most ``limit`` at a time
    (``CONFIRM_CONCURRENCY`` by default, read at call time). A job that
    raises is logged and does not affect the others. A job stopped by
    ``NotLeader`` stopped before a Fly call; the jobs after it stop the same
    way, at their first one."""
    semaphore = asyncio.Semaphore(limit or CONFIRM_CONCURRENCY)
    stopped: list[str] = []

    async def one(machine_id: str, job: Callable[[], Awaitable[object]]) -> None:
        async with semaphore:
            try:
                await job()
            except NotLeader:
                if not stopped:
                    logger.info(
                        f"Dead watcher stopped at machine {machine_id}: not the "
                        f"worker leader; the jobs after it stop the same way"
                    )
                stopped.append(machine_id)
            except Exception as e:
                logger.error(f"Dead watcher failed on machine {machine_id}: {e!r}")

    await asyncio.gather(*(one(machine_id, job) for machine_id, job in jobs))
