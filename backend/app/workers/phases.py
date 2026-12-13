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
  claim is younger than its state's deadline (``deadline_for``:
  ``STARTING_DEADLINE_SECONDS`` for ``starting``, ``DEADLINE_SECONDS`` for
  the other in-flight states). Past that age the dead watcher may take the
  row over, so an aged claim sends nothing even if nobody has yet.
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
from datetime import datetime
from typing import NamedTuple, Protocol, TypeVar

from sqlalchemy.ext.asyncio import AsyncSession

from app.db import states
from app.db.operations import (
    read_claim,
    read_machine_state,
    set_lock_timeout,
    set_statement_timeout,
)
from app.services.machine_service import (
    STEEL_HEALTH_INTERVAL_SECONDS,
    STEEL_HEALTH_TIMEOUT_SECONDS,
    MachineService,
)

logger = logging.getLogger(__name__)

SessionFactory = Callable[[], AsyncSession]

T = TypeVar("T")

# How long a row may stay in an in-flight state before the dead watcher takes
# it over. ``starting`` has a deadline of its own (``STARTING_DEADLINE_SECONDS``,
# below), long enough for the browser's boot; every other in-flight state
# (``provisioning``, ``stopping``, ``destroying``) uses this one.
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

# --- The browser's boot ---
#
# Fly reports a machine ``started`` about a second after the start request,
# but the browser (Steel) inside it answers its health check only later:
# on real Fly, Fly's ``steel_health`` check read ``passing`` about 7 seconds
# after the start event, and ``critical`` before. A machine is therefore made
# ``hot`` or ``assigned`` only once that check passes (``wait_until_healthy``
# with ``fly_health_probe``), and that wait is a part of the start: it runs
# under the start's claim, in ``starting``.
#
# The control plane cannot ask Steel itself: Steel listens on IPv4 only, and
# Fly's private network is IPv6, so its private address refuses the
# connection (seen from the control plane on real Fly). The only other route,
# Fly's proxy, routes nothing to a cordoned machine, which a machine reused
# after a release is. Fly's own check, read through the Machines API, is the
# signal.

# ``steel_health`` is not enough: Steel's API answers ``/v1/health`` (and
# most routes on port 3000) about 7 seconds after the start, before it
# launches Chromium; a WebSocket upgrade through Steel works about 28
# seconds after the start (measured inside a booting machine on real Fly).
# So a second check, ``chrome_cdp``, is required too: an HTTP GET of
# ``/v1/sessions/current/live-details``, which answers 500 until the browser
# is up and 200 from the second the upgrade works. Once both pass, the
# machine is given ``READY_SETTLE_SECONDS`` more.

# How long a start waits for Fly's checks to pass and settle once Fly has
# reported the machine started: ``chrome_cdp`` passes on a read within about
# 28s (browser up) + 10s (the check's interval) + 1s (our read) of the
# start, plus the 5s settle: about 44s. 90s is about twice that, on the two
# boots measured.
BROWSER_HEALTH_SECONDS = 90

# One read of the machine is given at most this long.
BROWSER_HEALTH_PROBE_SECONDS = 5

# Pause between two reads that did not show the check passing.
BROWSER_HEALTH_INTERVAL_SECONDS = 1.0

# The checks every browser machine carries (``MachineService.create_machine``);
# a start waits for all of them. A machine created before ``chrome_cdp`` was
# added has only ``steel_health``: it is never ready through the gate.
STEEL_HEALTH_CHECK = "steel_health"
CHROME_CDP_CHECK = "chrome_cdp"
REQUIRED_CHECKS = (STEEL_HEALTH_CHECK, CHROME_CDP_CHECK)

# Once every required check reads passing and fresh, reads must keep showing
# that for this long before the machine counts as ready: Steel accepts the
# WebSocket upgrade about 3 seconds after Chromium's port opens.
READY_SETTLE_SECONDS = 5

# How long after a machine's last start on Fly a critical check is not held
# against it: the longest boot a start waits for (90s), plus one evaluation
# of Fly's checks after the browser answers (their 10s interval and 5s
# timeout). Timed from Fly's ``start``/``started`` event (``last_start``),
# not from the row's last change, which every assignment resets. Used by the
# dead watcher and by a session's hot claim.
BOOT_GRACE_SECONDS = (
    BROWSER_HEALTH_SECONDS + STEEL_HEALTH_INTERVAL_SECONDS + STEEL_HEALTH_TIMEOUT_SECONDS
)  # 105 seconds

# The deadline of a ``starting`` row: the start request (30s), the wait for
# Fly to report it started (30s, which the HTTP client bounds at 35), then
# the browser's health wait (90s), all ``DEADLINE_MARGIN_SECONDS`` before the
# deadline, with 20 seconds to spare, as the old 90-second deadline had over
# the start and the wait alone. Only ``starting`` rows wait this long for the
# dead watcher; the other in-flight states keep ``DEADLINE_SECONDS``.
STARTING_DEADLINE_SECONDS = 180


def deadline_for(state: str) -> int:
    """How long a row may stay in the in-flight ``state`` before the dead
    watcher may take it over, and so how long a claim in that state may
    send under."""
    return STARTING_DEADLINE_SECONDS if state == states.STARTING else DEADLINE_SECONDS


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
    """Seconds until the claim reaches its state's deadline
    (``deadline_for``), by the database clock, or None if the committed row no longer has ``state`` and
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
    left = deadline_for(state) - (now - changed_at).total_seconds()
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
# bounds at 35; then the browser's health wait. All must end
# ``DEADLINE_MARGIN_SECONDS`` before the claim's deadline, so 30 + 35 + 60
# must fit in STARTING_DEADLINE_SECONDS - DEADLINE_MARGIN_SECONDS.
START_REQUEST_SECONDS = 30
START_WAIT_SECONDS = 30
_WAIT_CLIENT_SLACK_SECONDS = 5

assert (
    START_REQUEST_SECONDS
    + START_WAIT_SECONDS
    + _WAIT_CLIENT_SLACK_SECONDS
    + BROWSER_HEALTH_SECONDS
    < STARTING_DEADLINE_SECONDS - DEADLINE_MARGIN_SECONDS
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


class BrowserUnhealthy(FlyCallFailed):
    """Fly reported the machine started, but its ``steel_health`` check did
    not pass within ``BROWSER_HEALTH_SECONDS`` (or the time the claim had
    left). Handled as a failed start: the row stays ``starting``, and
    the dead watcher decides past the deadline from what Fly reports."""


# A probe of one machine's browser: True when it is healthy.
HealthProbe = Callable[[], Awaitable[bool]]

# What one read of a machine says about its ``steel_health`` check.
FRESH_PASSING = "fresh_passing"  # passing, evaluated since the machine's latest start
UNDATED_PASSING = "undated_passing"  # passing, but its age cannot be told
NOT_HEALTHY = "not_healthy"  # anything else


def _check_time(value: object) -> float | None:
    """A check's ``updated_at`` (RFC 3339, Fly's clock) as epoch seconds, or
    None when it cannot be read."""
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.timestamp()


def _latest_start(machine: dict) -> float | None:
    """The latest ``start`` event with status ``started``, as epoch seconds
    (Fly gives the timestamp in milliseconds, on its clock), or None when
    the machine reports no such readable event."""
    events = machine.get("events")
    if not isinstance(events, list):
        return None
    found = [
        e["timestamp"] / 1000
        for e in events
        if isinstance(e, dict)
        and e.get("type") == "start"
        and e.get("status") == "started"
        and isinstance(e.get("timestamp"), (int, float))
        and not isinstance(e.get("timestamp"), bool)
    ]
    return max(found) if found else None


def last_start(machine: dict | None) -> float | None:
    """When Fly last started the machine (its latest ``start`` event with
    status ``started``), as epoch seconds on Fly's clock; None when the read
    carries no such readable event."""
    return _latest_start(machine) if isinstance(machine, dict) else None


def _named_check(machine: dict | None, name: str) -> dict | None:
    """The machine's one check called ``name``, or None when the read
    carries no such check (or several) in a shape Fly documents."""
    if not isinstance(machine, dict) or not isinstance(machine.get("checks"), list):
        return None
    named = [c for c in machine["checks"] if isinstance(c, dict) and c.get("name") == name]
    if len(named) != 1 or not isinstance(named[0].get("status"), str):
        return None
    return named[0]


def check_status(machine: dict | None, name: str) -> str | None:
    """The status of the machine's one check called ``name``, or None."""
    found = _named_check(machine, name)
    return found["status"] if found is not None else None


def steel_health_status(machine: dict | None) -> str | None:
    """The status of the machine's one ``steel_health`` check, or None when
    the read carries no such check in a shape Fly documents."""
    return check_status(machine, STEEL_HEALTH_CHECK)


def any_check_critical(machine: dict | None) -> bool:
    """Whether any check on the machine reads ``critical`` (the dead
    watcher's rule, so ``chrome_cdp`` counts as ``steel_health`` does)."""
    checks = machine.get("checks") if isinstance(machine, dict) else None
    if not isinstance(checks, list):
        return False
    return any(isinstance(c, dict) and c.get("status") == "critical" for c in checks)


def lacks_cdp_check(machine: dict | None) -> bool:
    """Whether the read shows the machine's checks but no ``chrome_cdp``
    among them: a machine created before that check was added, which only
    ``steel_health`` could vouch for, and that is never ready. A read with
    no ``checks`` list at all says nothing either way."""
    if not isinstance(machine, dict) or not isinstance(machine.get("checks"), list):
        return False
    return _named_check(machine, CHROME_CDP_CHECK) is None and any(
        isinstance(c, dict) and c.get("name") == STEEL_HEALTH_CHECK for c in machine["checks"]
    )


def health_verdict(machine: dict | None) -> str:
    """What a read of a machine (``find_machine``) says about its browser.

    ``FRESH_PASSING`` only when the machine reads ``started`` and every
    check in ``REQUIRED_CHECKS`` (``steel_health`` and ``chrome_cdp``) is
    there exactly once, reads ``passing``, and has an ``updated_at`` not
    older than the machine's latest ``start`` event with status ``started``:
    each was evaluated since this boot, not left over from an earlier one.
    ``UNDATED_PASSING`` when they all read ``passing`` but the start event
    or any ``updated_at`` is missing or unreadable (and none is readably
    stale). ``NOT_HEALTHY`` for everything else: either check ``critical``
    or ``warning`` (what Fly reports for a stopped machine), a required
    check missing (a machine with ``steel_health`` alone is never ready),
    no ``checks`` list, any shape Fly does not document, a check older than
    the start, a machine not ``started``."""
    if not isinstance(machine, dict) or machine.get("state") != "started":
        return NOT_HEALTHY
    found = [_named_check(machine, name) for name in REQUIRED_CHECKS]
    if any(c is None or c["status"] != "passing" for c in found):
        return NOT_HEALTHY
    started = _latest_start(machine)
    times = [_check_time(c.get("updated_at")) for c in found]
    if started is not None and any(t is not None and t < started for t in times):
        return NOT_HEALTHY
    if started is None or any(t is None for t in times):
        return UNDATED_PASSING
    return FRESH_PASSING


def fly_health_probe(machine_svc: MachineService, machine_id: str) -> HealthProbe:
    """One read of ``machine_id`` from Fly (``find_machine``), answering
    whether its browser is ready by ``health_verdict``. Made right after
    Fly reported the machine started.

    A read is *passing* when it is ``FRESH_PASSING``, or when it is
    ``UNDATED_PASSING`` and the read before it was passing too and at least
    ``STEEL_HEALTH_INTERVAL_SECONDS`` have passed since Fly reported the
    machine started: Fly has then evaluated the checks at least once during
    this boot, so a ``passing`` left over from an earlier one would have
    been replaced (a stopped machine's check reads ``warning``, so one
    carried over is unlikely in the first place).

    The machine is ready once reads have stayed passing for
    ``READY_SETTLE_SECONDS`` since the first passing one, the settle: Steel
    accepts a WebSocket a few seconds after Chromium's port opens. A read
    that is not passing, or that fails, starts it all again.
    """
    loop = asyncio.get_running_loop()
    began = loop.time()
    undated_before = False
    passing_since: float | None = None

    async def probe() -> bool:
        nonlocal undated_before, passing_since
        try:
            verdict = health_verdict(await machine_svc.find_machine(machine_id))
        except BaseException:
            undated_before = False
            passing_since = None
            raise
        now = loop.time()
        if verdict == FRESH_PASSING:
            passing = True
        elif verdict == UNDATED_PASSING:
            passing = undated_before and now - began >= STEEL_HEALTH_INTERVAL_SECONDS
        else:
            passing = False
        undated_before = verdict == UNDATED_PASSING
        if not passing:
            passing_since = None
            return False
        if passing_since is None:
            passing_since = now
        return now - passing_since >= READY_SETTLE_SECONDS

    return probe


async def wait_until_healthy(
    probe: HealthProbe,
    end: float,
    *,
    is_leader: LeaderCheck | None = None,
) -> bool:
    """Probe until the browser is healthy: True then, False once
    ``BROWSER_HEALTH_SECONDS`` have passed or ``end`` (loop clock) is
    reached, whichever comes first. Reads only: nothing is changed on Fly
    and no transaction is opened.

    Each probe is bounded by ``BROWSER_HEALTH_PROBE_SECONDS`` and by the
    time left; a probe that raises, answers anything but healthy or runs out
    counts as not healthy, and the next follows after
    ``BROWSER_HEALTH_INTERVAL_SECONDS``. With ``is_leader`` given, it is
    asked before each probe; ``NotLeader`` is raised, and no more probes
    made, when it answers False.
    """
    loop = asyncio.get_running_loop()
    # Read at call time, so they can be patched.
    limit = min(end, loop.time() + BROWSER_HEALTH_SECONDS)
    probe_seconds = BROWSER_HEALTH_PROBE_SECONDS
    interval = BROWSER_HEALTH_INTERVAL_SECONDS
    while True:
        left = limit - loop.time()
        if left <= 0:
            return False
        require_leader(is_leader)
        try:
            async with asyncio.timeout(min(probe_seconds, left)):
                healthy = await probe() is True
        except Exception:
            healthy = False
        if healthy:
            return True
        left = limit - loop.time()
        if left <= 0:
            return False
        await asyncio.sleep(min(interval, left))


async def start_and_wait(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    claim: Claim,
    *,
    is_leader: LeaderCheck | None = None,
) -> bool:
    """Phase 2 of a cold start or a warm-up: ask Fly to start the claimed
    machine, wait until Fly reports it started, then read the machine until
    Fly's ``steel_health`` check passes (``wait_until_healthy`` with
    ``fly_health_probe``).

    The start is re-checked like any mutation. The whole phase, re-check,
    start, wait and health wait together, ends ``DEADLINE_MARGIN_SECONDS``
    before the claim's deadline (``STARTING_DEADLINE_SECONDS``): the instant
    is fixed at the re-check and bounds the waits too, so the total is
    enforced, not left to the per-call timeouts adding up. The wait asks Fly
    for no more than ``START_WAIT_SECONDS`` and no more than the time left
    allows; the health wait lasts no more than ``BROWSER_HEALTH_SECONDS``.

    Returns False, with nothing sent, when the claim no longer holds. Raises
    ``FlyCallFailed`` when the start fails, the wait fails or ends without
    the machine started, or time runs out; ``BrowserUnhealthy`` (a
    ``FlyCallFailed``) when the browser does not answer healthy in time.
    With ``is_leader`` given, it is asked before the start, before the wait
    and before each read of the check; ``NotLeader`` is raised, with nothing more
    sent or read, when it answers False.
    """
    loop = asyncio.get_running_loop()
    end = await claim_window(
        session_factory, claim, deadline_for(claim.state), is_leader=is_leader
    )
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
    began = loop.time()
    if not await wait_until_healthy(
        fly_health_probe(machine_svc, claim.machine_id), end, is_leader=is_leader
    ):
        raise BrowserUnhealthy(
            f"Fly's {' and '.join(REQUIRED_CHECKS)} checks did not pass and settle within "
            f"{loop.time() - began:.0f}s of Fly reporting the machine started"
        )
    logger.info(
        f"Machine {claim.machine_id}: browser healthy {loop.time() - began:.1f}s "
        f"after Fly reported it started"
    )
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
