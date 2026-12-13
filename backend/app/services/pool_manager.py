"""Pool manager: session creation, release and extension, and the admin
machine actions.

Every flow that calls Fly runs in three phases: commit the intent in its own
short transaction, call Fly with no transaction or connection held, and commit
the outcome guarded on the machine's state and generation (see
``app.services.machine_flows`` and ``app.workers.phases``). Phases pass IDs
and generations, never ORM objects, and every flow commits before it returns,
so a route that awaits it responds only after its writes are durable.

Lock order in every transaction here: the ``pool_config`` row, then the
session, then the machine. No transaction holds more than one session and
machine pair. Every lock wait is bounded (``set_lock_timeout``); a wait that
runs out rolls the whole transaction back and raises ``LockBusy``.

Allocation (anything that adds a session row) takes the ``pool_config`` row
shared and reads the pause flag under it, so it is serialised with pool stop,
which takes the row exclusively.

Session creation is bounded as a whole (``CREATE_DEADLINE_SECONDS``), and
every transaction it opens carries statement and idle-in-transaction
timeouts besides the lock timeout. It never leaves a live session that
nobody received: it checks that the client is still connected immediately
before the commit that makes the session live, and again after it; a
session committed for a client that has gone, or for a request that ran
out of time, is ended in the background through the release flow
(``_end_orphan``).

A hot machine is handed out only once Fly has reported it ``started``: the
database alone cannot know that it still runs. The hot claim is three
phases of its own (``hot → starting`` committed, one read from Fly with no
transaction open, the outcome committed guarded on the claim).
"""

import asyncio
import logging
import secrets
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta

from app.config import settings
from app.db import engine as db_engine
from app.db import operations as ops
from app.db import states
from app.services.machine_flows import (
    COLD,
    READY,
    STOPPED_TAKEN_OVER,
    STOPPING,
    TAKEN_OVER,
    UNCONFIRMED,
    PoolPaused,
    commit_started,
    register_traffic,
    release_deadline,
    start_claimed,
    stop_claimed,
    stop_confirmed,
)
from app.services.machine_service import READY_EXEC_TIMEOUT_SECONDS, MachineService
from app.services.proxy_service import ProxyService
from app.services.session_service import SessionService
from app.workers import phases
from app.workers.phases import Claim, FlyCallFailed, LeaderCheck, SessionFactory

logger = logging.getLogger(__name__)

SESSION_ROUTING_NOT_CONFIGURED = (
    "Session routing is not configured: BROWSER_PROXY_DOMAIN must be set "
    "when running on Fly"
)


# Steel's live viewer page, on the session's URL. Steel answers it at
# /v1/sessions/debug (HTML); it has no /viewer route. Verified on a live
# machine through the proxy against the pinned image
# ghcr.io/steel-dev/steel-browser-api@sha256:8611271220544ef5c0822dc6da1362e260349cc822a37cb63628333d6aca740e
# on 13 December 2026.
VIEWER_PATH = "/v1/sessions/debug"


class RoutingNotConfigured(RuntimeError):
    """Session creation is refused: no proxy domain on Fly."""

    def __init__(self) -> None:
        super().__init__(SESSION_ROUTING_NOT_CONFIGURED)

# Cold machines a session request tries before it gives up.
COLD_START_ATTEMPTS = 3

# Hot machines a session request claims and checks before it moves on to
# the cold ones: the same limit.
HOT_CLAIM_ATTEMPTS = COLD_START_ATTEMPTS

# The database alone does not know whether a hot machine is still running
# (a browser that crashed stops its machine). So a hot claim reads the
# machine from Fly once before it hands it out, bounded by this; a read that
# fails or runs out leaves the machine to the dead watcher, as a failed
# start does.
HOT_CHECK_SECONDS = 5

# Fly's ``started`` and ``steel_health`` do not show that Chromium still
# runs: Steel's API stays up when its browser dies. So a hot machine Fly
# reports started is also probed (``MachineService.browser_ready``, the exec
# probe a start waits for) before it is handed out. Each look is bounded by
# ``HOT_PROBE_SECONDS``, the bound every probe caller uses
# (``phases.BROWSER_HEALTH_PROBE_SECONDS``): above the exec's own 5-second
# timeout, so Fly's 408 is seen as "not ready" rather than cut off as
# "unknown" (one exec call took 0.05 to 0.12 seconds on real Fly, a hung
# Chromium about 3, the probe's own request timeout); a "not ready" gets a
# second look ``HOT_RECHECK_PAUSE_SECONDS`` later (the dead watcher's pause,
# ``phases.READY_RECHECK_PAUSE_SECONDS``), and only "not ready" twice keeps
# the machine from the session. An answer that is not a definite "not
# ready" (``ReadinessUnknown``, a transport error, the look running out of
# time) fails open: the machine is handed out on Fly's ``started``, as every
# hot machine was before this probe, with a warning. An outage of Fly's
# exec API must not stop every hot allocation; the cold path's gate would
# meet the same outage anyway.
HOT_PROBE_SECONDS = phases.BROWSER_HEALTH_PROBE_SECONDS  # 8
HOT_RECHECK_PAUSE_SECONDS = phases.READY_RECHECK_PAUSE_SECONDS
# The probe's whole budget: two looks and the pause between them.
HOT_PROBE_BUDGET_SECONDS = 2 * HOT_PROBE_SECONDS + HOT_RECHECK_PAUSE_SECONDS  # 19

# A look must outlast the exec's own timeout, or Fly's 408 ("not ready")
# could never arrive before the look is cut off as "unknown".
assert HOT_PROBE_SECONDS > READY_EXEC_TIMEOUT_SECONDS

# What that read found.
_HOT_STARTED = "started"
_HOT_STOPPED = "stopped"
_HOT_GONE = "gone"  # 404, or reported destroyed
_HOT_UNREADABLE = "unreadable"  # the read failed or ran out of time
_HOT_OTHER = "other"  # any other state Fly reported
# Started, but Fly's health check is critical long after its last start
# (past ``phases.BOOT_GRACE_SECONDS``): a browser that has died.
_HOT_UNHEALTHY = "unhealthy"
# Started, steel_health fine, but the readiness probe said "not ready" on two
# looks: Chromium has died while Steel's API stayed up.
_HOT_NOT_READY = "not_ready"

# States each admin machine action accepts; anything else answers 409, decided
# before any Fly call.
ADMIN_STOP_FROM = frozenset({states.HOT, states.ASSIGNED})
ADMIN_START_FROM = frozenset({states.COLD})
# Destroy accepts every state not already on the destroy path.
ADMIN_DESTROY_FROM = states.NOT_DESTROYED - states.DESTROY_PATH


class LockBusy(RuntimeError):
    """A row lock wait ran out. The transaction was rolled back and the
    request can be retried. By default nothing was changed; a flow that
    gives up after earlier phases committed says what is left."""

    NOTHING_CHANGED = "Timed out waiting for a database lock; nothing was changed. Retry."

    def __init__(self, message: str | None = None) -> None:
        super().__init__(message or self.NOTHING_CHANGED)


# What a lock timeout leaves once a machine has been claimed and started.
_STARTED_THEN_BUSY = (
    "Timed out waiting for a database lock after a machine was claimed and "
    "started; no session was created, and the machine is left starting for "
    "the dead watcher to recover. Retry."
)

# What a lock timeout leaves once a hot machine has been claimed and
# checked: it may be left starting.
_CLAIMED_THEN_BUSY = (
    "Timed out waiting for a database lock after a machine was claimed; no "
    "session was created, and a machine left starting is recovered by the "
    "dead watcher. Retry."
)


class AllocationFailed(Exception):
    """The session was committed, but its machine could not be made routable
    (the uncordon failed, or the machine was taken over first). The API
    answers 502; the message says whether the session was ended, or, if the
    clean-up could not end it, when it expires."""


# A failed allocation's clean-up (the release of its session) is retried
# this many times when its lock wait runs out, pausing in between.
CLEANUP_ATTEMPTS = 3
CLEANUP_PAUSE_SECONDS = 0.5


class NoMachines(RuntimeError):
    """No machine could be allocated. The message goes to the client, so it
    never carries a failed Fly call's error; that is logged."""


# --- Session creation's bounds ---
#
# A creation request is bounded as a whole, so that a database or a Fly API
# that stops answering cannot hold it, and so that it cannot complete long
# after its client gave up. The deadline is built from the phase budgets of
# an allocation that goes all the way: two hot attempts (a hot machine Fly
# reports stopped or gone, then another), then one cold start, then the
# uncordon and metadata writes of a normal registration.
#
# A cold start includes the wait for the browser to be ready
# (``phases.BROWSER_HEALTH_SECONDS``): a WebSocket upgrade against Steel,
# probed inside the machine, works about 25 to 28 seconds after the start on
# real Fly, and a session is never answered before it does. That wait is the
# largest part of a cold start's budget.
#
# Any attempt after the first of its kind (another hot machine, another cold
# start) begins only while what is left of the deadline still holds its
# whole budget, and for another hot machine a cold start's after it
# (``_room_for``): as long as each phase stays within the budget counted
# for it, a slow attempt never leaves a cold start to be cut off part-way,
# stranding a started machine in ``starting``. The budgets count lock waits
# (bounded at 5 seconds) and the Fly calls' and the health wait's bounds; a
# statement that is slow without waiting for a lock may take up to the
# 10-second statement timeout, so a database slow in that way can still push
# a cold start past the deadline, and the dead watcher then recovers the
# machine. The two hot attempts and the cold start fit with registration's
# 10 seconds to spare. A cold machine that fails fast (its start refused,
# its claim taken over) is followed by the next one; one that fails slowly
# (a start that hangs to its 30-second bound, a browser that is not ready
# within its 60 seconds) leaves less than a whole cold start's budget, so
# the request then answers 503 and that machine stays ``starting`` for the
# dead watcher, as after any failed start. In the normal case a cold start
# takes Chromium's boot, about 25 to 35 seconds on real Fly.
HOT_ATTEMPT_SECONDS = (
    ops.LOCK_TIMEOUT_SECONDS  # the claim
    + HOT_CHECK_SECONDS  # the read from Fly
    + HOT_PROBE_BUDGET_SECONDS  # the readiness probe: two looks and a pause
    + ops.LOCK_TIMEOUT_SECONDS  # the outcome, or the skip's write
)  # 34 seconds
COLD_ATTEMPT_SECONDS = (
    ops.LOCK_TIMEOUT_SECONDS  # the claim
    + phases.START_REQUEST_SECONDS
    + phases.START_WAIT_SECONDS
    + phases._WAIT_CLIENT_SLACK_SECONDS  # the wait, as the HTTP client bounds it
    + phases.BROWSER_HEALTH_SECONDS  # the browser's boot
    + ops.LOCK_TIMEOUT_SECONDS  # the outcome
)  # 135 seconds
REGISTRATION_SECONDS = 10
CREATE_DEADLINE_SECONDS = (
    2 * HOT_ATTEMPT_SECONDS + COLD_ATTEMPT_SECONDS + REGISTRATION_SECONDS
)  # 213 seconds

# The database's side of the same bound, on every transaction a creation
# opens (``ops.bounded_sessions``), besides the lock timeout. The statement
# timeout is above the lock timeout, so that a lock wait that runs out is
# still answered as one (503 ``lock_timeout``); the idle timeout ends, on
# the server, a transaction whose request was cut off between a statement
# and its commit, so that it cannot keep the rows it locked.
CREATE_STATEMENT_TIMEOUT = "10s"
CREATE_IDLE_TIMEOUT = "10s"

# Release reasons of a session a creation committed and never handed out.
CLIENT_GONE = "client_gone"  # the client disconnected
CREATE_DEADLINE = "create_deadline"  # the request ran past its deadline
CREATE_CANCELLED = "create_cancelled"  # the request was cancelled (shutdown)
CREATE_FAILED = "create_failed"  # an unexpected error after the commit
# The release reason of a failed allocation's own clean-up (``_abandon``).
ALLOCATION_FAILED = "allocation_failed"

# Ending such a session runs in the background, so the answer is not held
# up: each attempt (wait for the commit's outcome, then the release's phase
# 1) is bounded by ORPHAN_ATTEMPT_SECONDS; a failed one is retried, pausing
# ORPHAN_PAUSE_SECONDS and twice as long each time up to
# ORPHAN_MAX_PAUSE_SECONDS, for as long as the session's TTL. Past its TTL
# the TTL enforcer ends the session anyway.
ORPHAN_ATTEMPT_SECONDS = 15
ORPHAN_PAUSE_SECONDS = 1.0
ORPHAN_MAX_PAUSE_SECONDS = 10.0

assert ORPHAN_ATTEMPT_SECONDS > 2 * ops.LOCK_TIMEOUT_SECONDS


class ClientGone(RuntimeError):
    """The client disconnected before its session was handed out. Nobody
    reads the answer (499 ``client_gone``, for the logs); what became of the
    session is in the message and the log."""


class CreateTimedOut(RuntimeError):
    """Session creation ran past ``CREATE_DEADLINE_SECONDS``. The API
    answers 504 ``session_create_timeout``; the message says what became of
    the session."""

    def __init__(self, seconds: float, stage: str) -> None:
        self.stage = stage
        outcome = {
            _NOTHING: "no session was created",
            _COMMITTING: (
                "no session was handed out; if one was committed as time ran "
                "out, it is ended as soon as the database answers"
            ),
            _COMMITTED: "the session it created was not handed out and is being ended",
        }.get(stage, "no session was handed out")
        super().__init__(
            f"Session creation did not finish within {seconds:g} seconds; "
            f"{outcome}. Retry."
        )


# How far a creation has got (``_Creation.stage``): what a creation that
# ends without handing its session out must clean up.
_NOTHING = "nothing"  # no session row can exist
_COMMITTING = "committing"  # the session's commit is in flight: outcome unknown
_COMMITTED = "committed"  # the session is committed and live
_SETTLED = "settled"  # handed out, or already ended by this request


@dataclass
class _Creation:
    """One session creation in progress."""

    session_id: str
    ttl: int
    is_disconnected: Callable[[], Awaitable[bool]] | None
    stage: str = _NOTHING
    machine_id: str | None = None
    deadline_passed: bool = False
    # When the deadline passes, on the event loop's clock.
    ends_at: float = float("inf")

    def time_left(self) -> float:
        return self.ends_at - asyncio.get_running_loop().time()

    async def client_gone(self) -> bool:
        """Whether the client has disconnected. A check that fails counts as
        connected: the request goes on as it would without the check."""
        if self.is_disconnected is None:
            return False
        try:
            return bool(await self.is_disconnected())
        except Exception as e:
            logger.warning(
                f"Session {self.session_id}: could not tell whether the client is "
                f"still connected ({e!r}); going on as if it were"
            )
            return False

    def committing(self, machine_id: str) -> None:
        self.stage, self.machine_id = _COMMITTING, machine_id

    def committed(self) -> None:
        self.stage = _COMMITTED


# Tasks a creation started and does not wait for (clean-ups, and creations
# cut off at the deadline while they unwind), referenced until they end.
_background: set[asyncio.Task] = set()


def _spawn(coro, name: str) -> asyncio.Task:
    """Run ``coro`` in the background. It inherits the request's context, so
    its log lines carry the request ID."""
    return _keep(asyncio.create_task(coro, name=name))


def _keep(task: asyncio.Task) -> asyncio.Task:
    _background.add(task)
    task.add_done_callback(_ended)
    return task


def _ended(task: asyncio.Task) -> None:
    _background.discard(task)
    if not task.cancelled() and task.exception() is not None:
        error = task.exception()
        if not isinstance(error, (ClientGone, CreateTimedOut)):
            logger.error(f"{task.get_name()} failed: {error!r}")


def background_tasks() -> set[asyncio.Task]:
    """The creations' background tasks still running."""
    return set(_background)


# The last part of ``drain_background``'s time, kept for cancelled tasks to
# unwind.
_CANCEL_GRACE_SECONDS = 1.0


async def drain_background(seconds: float) -> int:
    """At shutdown: wait for the creations' background tasks (the clean-ups
    of sessions committed for nobody, machines being returned), then cancel
    any still running, so none runs on after the HTTP client and the
    database engine are closed. Returns within ``seconds`` in all, the last
    ``_CANCEL_GRACE_SECONDS`` of it for cancelled tasks to unwind. Returns
    how many were cancelled. Never raises an ``Exception``.

    The set is read again each time a task ends: a creation cut off by the
    server's drain, or cancelled here, starts its clean-up only as it
    unwinds, after the wait began, and that clean-up is waited for too."""
    if not background_tasks():
        return 0
    loop = asyncio.get_running_loop()
    grace = min(_CANCEL_GRACE_SECONDS, seconds / 2)
    end = loop.time() + seconds - grace
    logger.info(
        f"Waiting up to {seconds:g}s for {len(background_tasks())} creation clean-up(s)"
    )
    while (pending := background_tasks()) and (left := end - loop.time()) > 0:
        await asyncio.wait(pending, timeout=left, return_when=asyncio.FIRST_COMPLETED)
    cancelled = background_tasks()
    for task in cancelled:
        task.cancel()
    if cancelled:
        logger.warning(
            f"{len(cancelled)} creation clean-up(s) still running after "
            f"{seconds - grace:g}s were cancelled: "
            f"{sorted(t.get_name() for t in cancelled)}; a session they had not "
            f"ended stays live until its TTL, and a machine left in flight is "
            f"recovered by the dead watcher"
        )
        # Cancelled creations may start clean-ups as they unwind: those are
        # given what is left of the grace too, then cancelled in turn.
        grace_end = loop.time() + grace
        while (pending := background_tasks()) and (left := grace_end - loop.time()) > 0:
            await asyncio.wait(pending, timeout=left, return_when=asyncio.FIRST_COMPLETED)
        for task in background_tasks():
            task.cancel()
    return len(cancelled)


class MachineNotFound(LookupError):
    pass


class WrongState(Exception):
    """An admin action found the machine in a state it does not accept."""

    def __init__(self, machine_id: str, found: str | None, accepted) -> None:
        self.machine_id = machine_id
        self.found = found
        self.accepted = frozenset(accepted)
        super().__init__(
            f"Machine {machine_id} is {found}; this action needs one of "
            f"{', '.join(sorted(self.accepted))}"
        )


class StartFailed(Exception):
    """An admin start's Fly call failed. The machine stays ``starting`` until
    the dead watcher reconciles it. The message goes to the client; the Fly
    error is its cause, for the logs."""


class ExtendRefused(ValueError):
    """An extend refused for the session's state or the TTL limit; nothing
    was changed. ``code`` is the API's error code, the message the client's."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


# Outcomes of a release's phase 1.
RELEASED = "released"  # this call ended the session
ALREADY_ENDED = "already_ended"  # the session was no longer live
NOT_FOUND = "not_found"
NOT_EXPIRED = "not_expired"  # a TTL release found the session extended


@dataclass(frozen=True)
class ReleaseStart:
    """What a release's phase 1 did. ``claim`` is the machine claim to stop
    (``assigned → stopping``, committed) when the session was bound to its
    machine; None when it was not, or when nothing was ended. ``status`` is
    the session's status when it was found not live."""

    outcome: str
    claim: Claim | None = None
    status: str | None = None


@dataclass(frozen=True)
class ReleaseResult:
    outcome: str
    # COLD, STOPPING, TAKEN_OVER, UNCONFIRMED or STOPPED_TAKEN_OVER
    # (machine_flows) when a stop ran; None when no machine was claimed.
    machine: str | None = None
    status: str | None = None

    @property
    def stop_confirmed(self) -> bool | None:
        """Whether Fly reported the machine stopped (``machine_flows.
        stop_confirmed``); None when no stop ran."""
        return stop_confirmed(self.machine)


def _unhealthy_past_grace(fresh: dict) -> bool:
    """Whether a read of a hot machine shows a browser that has died: Fly's
    ``steel_health`` (any check) ``critical``, as the dead watcher counts
    it, and the machine last started over
    ``phases.BOOT_GRACE_SECONDS`` ago by Fly's ``start``/``started`` event
    (against this host's clock). Inside the grace, with no readable start
    event, or with the checks ``passing``, ``warning`` or in an unknown
    shape, it is not: the machine is handed out as before."""
    if not phases.any_check_critical(fresh):
        return False
    started = phases.last_start(fresh)
    if started is None:
        return False
    return time.time() - started >= phases.BOOT_GRACE_SECONDS


def _room_for(creation: "_Creation", seconds: float) -> bool:
    """Whether what is left of the creation's deadline still holds
    ``seconds``: an attempt's whole budget, and what must follow it."""
    return creation.time_left() >= seconds


async def _rollback_on_lock_timeout(coro, message: str | None = None):
    """Await ``coro``; a lock wait that ran out becomes ``LockBusy`` (with
    ``message`` when earlier phases have committed something). The
    transaction it ran in has already been rolled back by its session's
    context manager."""
    try:
        return await coro
    except Exception as e:
        if ops.is_lock_timeout(e):
            raise LockBusy(message) from e
        raise


class PoolManager:
    """Core pool logic: claim machines, create and end sessions."""

    def __init__(
        self,
        machine_svc: MachineService,
        session_svc: SessionService,
        proxy_svc: ProxyService,
        session_factory: SessionFactory | None = None,
    ):
        self.machine_svc = machine_svc
        self.session_svc = session_svc
        self.proxy_svc = proxy_svc
        self._session_factory = session_factory

    @property
    def session_factory(self) -> SessionFactory:
        """The factory given, or the application's, looked up at each use."""
        return self._session_factory or db_engine.async_session_factory

    # --- Session creation ---

    def _session_urls(self, session_id: str) -> dict:
        proxy_url = self.proxy_svc.get_proxy_url(session_id)
        if settings.use_browser_proxy:
            ws_base = f"wss://{session_id}.{settings.browser_proxy_domain}"
        else:
            ws_base = f"wss://{settings.fly_browser_app}.fly.dev"
        return {
            "websocket_url": ws_base,
            "viewer_url": f"{proxy_url}{VIEWER_PATH}",
            "proxy_url": proxy_url,
        }

    @property
    def creation_sessions(self) -> SessionFactory:
        """The session factory, with every transaction bounded in the
        database for session creation (``CREATE_STATEMENT_TIMEOUT``,
        ``CREATE_IDLE_TIMEOUT``)."""
        return ops.bounded_sessions(
            self.session_factory,
            statement_timeout=CREATE_STATEMENT_TIMEOUT,
            idle_timeout=CREATE_IDLE_TIMEOUT,
        )

    async def create_session(
        self,
        ttl: int | None = None,
        api_key: str | None = None,
        region: str | None = None,
        *,
        is_disconnected: Callable[[], Awaitable[bool]] | None = None,
    ) -> dict:
        """Allocate a machine and create a live session on it.

        1. Hot path, three phases: a ``hot`` machine is claimed (``hot →
           starting``) and committed; it is read from Fly once
           (``HOT_CHECK_SECONDS``) with no transaction open; only if Fly
           reports it ``started`` and its browser is not "not ready" on two
           looks of the readiness probe (``_probe_hot``; an unknown answer
           fails open) does one transaction move it ``starting →
           assigned`` (guarded on the claim's generation, linked to the
           session) and insert the session ``live``. A machine Fly reports
           ``stopped`` goes to ``cold``, one gone (404, ``destroyed``) to
           ``destroyed``, each by a guarded write; one whose read failed or
           that Fly reports in another state stays ``starting`` for the dead
           watcher, as a failed start does. Each skip is logged. After a
           definite answer (``stopped``, gone) the next hot machine is
           tried, up to ``HOT_CLAIM_ATTEMPTS`` and while the deadline has
           room for it (``_room_for``); after any other (a failed or timed
           out read, another state) the hot path ends at once and the cold
           path begins, so a Fly API that does not answer does not strand
           one hot machine after another in ``starting``. A database error
           in a skip's write aborts the request, as anywhere else.
        2. Otherwise the cold path: up to ``COLD_START_ATTEMPTS`` cold
           machines, never the same one twice. Each is claimed (``cold →
           starting``) and committed, started and waited for within the
           claim's deadline, until Fly reports it started and then until
           its browser is ready (``phases.
           wait_until_healthy``), then one transaction moves it ``starting
           → assigned`` (guarded on the claim's generation) and inserts the
           session, so a session is never answered before its browser is
           listening. Only a failed Fly start or wait, a browser not ready
           in time, or a claim taken over, moves on to the next
           machine (while the deadline has room for it); that machine stays
           ``starting`` for the dead watcher. A database error aborts the
           request.
        3. After the commit: uncordon, retried up to three times, each
           attempt re-checked against the assignment; then the session
           metadata, best effort. If the machine cannot be made routable
           (a cordoned machine is unreachable even when pinned by ID), the
           allocation has failed: the session is ended and the machine
           released through the release flow, and ``AllocationFailed`` is
           raised (502). The session is never handed out.

        Every transaction that adds the session takes the ``pool_config``
        row shared and refuses with ``PoolPaused`` if the pool is paused.

        Bounded as a whole by ``CREATE_DEADLINE_SECONDS``, and each of its
        transactions in the database (``creation_sessions``). At the deadline
        it answers ``CreateTimedOut`` at once; the work is cancelled and
        unwinds in the background, and a session it may have committed is
        ended there (``_end_orphan``). Machines it left in flight are
        recovered by the dead watcher, as after any interrupted Fly call.

        ``is_disconnected`` (the route passes Starlette's
        ``request.is_disconnected``) is asked immediately before the commit
        that makes the session live: a client that has gone gets nothing
        committed (a checked hot machine goes back to ``hot``; a started
        cold machine is stopped and returned to ``cold``), and ``ClientGone`` is
        raised. It is asked again once the commit has returned and once the
        machine is routable: a session committed for a client that has gone
        is ended at once, in the background, through the release flow
        (reason ``client_gone``).

        Raises ``RuntimeError`` subclasses for answers the API maps to 503:
        no proxy domain, ``PoolPaused``, ``NoMachines``, ``LockBusy``;
        ``AllocationFailed`` (502), ``CreateTimedOut`` (504) and
        ``ClientGone`` (499, for the logs).
        """
        # Refuse before claiming anything: without a proxy domain there is no
        # per-session URL to hand out (see Settings.session_routing_configured).
        if not settings.session_routing_configured:
            raise RoutingNotConfigured()

        ttl = ttl or settings.default_session_ttl
        # The session ID is the only credential the proxy checks, so it must
        # be unguessable. Lowercase hex keeps it a valid DNS label.
        session_id = secrets.token_hex(16)
        creation = _Creation(session_id, ttl, is_disconnected)
        seconds = CREATE_DEADLINE_SECONDS  # read at call time, so it can be patched
        creation.ends_at = asyncio.get_running_loop().time() + seconds
        task = asyncio.create_task(
            self._create(creation, api_key, ttl), name=f"create session {session_id}"
        )
        try:
            done, _ = await asyncio.wait({task}, timeout=seconds)
            if not done:
                creation.deadline_passed = True
        finally:
            # The deadline passed, or this request itself was cancelled: the
            # creation unwinds on its own (see _after_failure).
            if not task.done():
                task.cancel()
                _keep(task)
        if not done:
            error = CreateTimedOut(seconds, creation.stage)
            logger.warning(
                f"Session {session_id}: creation ran past its {seconds:g}s deadline "
                f"({creation.stage}); {error}"
            )
            raise error
        return task.result()

    async def _create(self, creation: _Creation, api_key, ttl) -> dict:
        session_id = creation.session_id
        urls = self._session_urls(session_id)
        try:
            hot_tried: list[str] = []
            allocated = await self._assign_hot(creation, api_key, ttl, urls, hot_tried)
            if allocated is None:
                allocated = await self._assign_cold(
                    creation, api_key, ttl, urls, claimed_before=bool(hot_tried)
                )
            claim, view = allocated

            if await creation.client_gone():
                raise ClientGone(
                    f"The client disconnected while session {session_id} was "
                    f"being committed; it is being ended"
                )
            registered = await register_traffic(
                self.creation_sessions, self.proxy_svc, claim, session_id
            )
            if registered == READY:
                if await creation.client_gone():
                    raise ClientGone(
                        f"The client disconnected while machine {claim.machine_id} "
                        f"was made routable for session {session_id}; the session "
                        f"is being ended"
                    )
                creation.stage = _SETTLED
                return view
            why = (
                "was taken over before the session could be handed out"
                if registered == TAKEN_OVER
                else "could not be made routable"
            )
            ended = await self._abandon(session_id, claim, view["expires_at"])
            creation.stage = _SETTLED
            raise AllocationFailed(f"Machine {claim.machine_id} {why}; {ended}")
        except BaseException as e:
            self._after_failure(creation, e)
            raise

    def _after_failure(self, creation: _Creation, error: BaseException) -> None:
        """A creation ends without handing its session out. A session it
        committed, or may have committed, is ended in the background."""
        if creation.stage not in (_COMMITTING, _COMMITTED):
            return
        if isinstance(error, ClientGone):
            reason = CLIENT_GONE
        elif isinstance(error, asyncio.CancelledError):
            reason = CREATE_DEADLINE if creation.deadline_passed else CREATE_CANCELLED
        else:
            reason = CREATE_FAILED
        commit_unknown = creation.stage == _COMMITTING
        logger.warning(
            f"Session {creation.session_id} on machine {creation.machine_id} was "
            + ("possibly committed (the commit's outcome is unknown)" if commit_unknown else "committed")
            + f" but not handed out ({reason}: {error!r}); ending it in the background"
        )
        creation.stage = _SETTLED
        _spawn(
            self._end_orphan(
                creation.session_id,
                creation.machine_id,
                reason,
                commit_unknown=commit_unknown,
                ttl=creation.ttl,
            ),
            name=f"end session {creation.session_id}",
        )

    async def _end_orphan(
        self,
        session_id: str,
        machine_id: str | None,
        reason: str,
        *,
        commit_unknown: bool,
        ttl: int,
    ) -> str:
        """Make sure a session a creation committed, or may have committed,
        and never handed out is not left live: end it through the release
        flow (phase 1, then the stop), with ``reason``.

        When the commit's outcome is unknown (the request was cut off during
        it), first wait until no transaction holds the machine's row for a
        write: the creation's transaction wrote that row, so once the wait
        returns its commit has landed or it has been rolled back for good,
        and the release's answer is final (a session that does not exist was
        never committed). Each attempt is bounded by
        ``ORPHAN_ATTEMPT_SECONDS``; failed attempts (a database that does not
        answer, a lock wait that runs out) are retried, pausing longer each
        time, for as long as the session's TTL. Returns the release's phase 1
        outcome, or ``"gave_up"``. Never raises an ``Exception``."""
        loop = asyncio.get_running_loop()
        give_up_at = loop.time() + ttl
        pause = ORPHAN_PAUSE_SECONDS
        attempt = 0
        while True:
            attempt += 1
            try:
                async with asyncio.timeout(ORPHAN_ATTEMPT_SECONDS):
                    if commit_unknown and machine_id is not None:
                        await self._wait_for_machine_writers(machine_id)
                    start = await self.begin_release(
                        session_id, reason, sessions=self.creation_sessions
                    )
                break
            except Exception as e:
                if loop.time() + pause >= give_up_at:
                    logger.error(
                        f"Could not end session {session_id} on machine {machine_id} "
                        f"({reason}) in {attempt} attempts, the last failing with "
                        f"{e!r}; if it was committed it stays live until its TTL "
                        f"({ttl}s) ends it"
                    )
                    return "gave_up"
                logger.warning(
                    f"Could not end session {session_id} yet ({reason}, attempt "
                    f"{attempt}): {e!r}; retrying in {pause:g}s"
                )
                await asyncio.sleep(pause)
                pause = min(pause * 2, ORPHAN_MAX_PAUSE_SECONDS)
        if start.outcome == NOT_FOUND:
            logger.info(f"Session {session_id} was never committed; nothing to end")
        elif start.outcome == ALREADY_ENDED:
            claim, found = await self._own_stop_left(session_id, machine_id, reason)
            if claim is None:
                logger.info(f"Session {session_id} was no longer live ({found})")
                return start.outcome
            # A release made by this creation (an earlier attempt of this
            # clean-up, or the failed allocation's) ended the session and
            # claimed its machine, then was cut off before it could stop it.
            machine = await self.finish_release(claim, reason)
            logger.warning(
                f"Session {session_id} was ended ({found}) by a release of this "
                f"creation that was cut off before its stop; machine "
                f"{machine_id}: {machine}"
            )
            return RELEASED
        else:
            machine = None
            if start.claim is not None:
                machine = await self.finish_release(start.claim, reason)
            logger.warning(
                f"Session {session_id} ended ({reason}): committed but never handed "
                f"out; machine {machine_id}: {machine or 'not stopped by this release'}"
            )
        return start.outcome

    async def _own_stop_left(
        self, session_id: str, machine_id: str | None, reason: str
    ) -> tuple[Claim | None, str]:
        """For a session found no longer live: the machine claim a release
        made by this creation left, if any. That is the case when the
        session was released with this clean-up's ``reason``, or with
        ``allocation_failed`` by the creation's own failed-allocation
        clean-up (``_abandon``, cut off by the deadline after its phase 1),
        and its machine is ``stopping``, moved there last by that release
        (its phase 1 writes ``session_released: <reason>``), so the
        machine's generation is the one that move produced. Returns the
        claim (or None) and a description of what was found, for the log."""
        async with self.creation_sessions() as db:
            session = await ops.get_session(db, session_id)
            found = (
                f"{session.status}, reason {session.release_reason}"
                if session is not None
                else "missing"
            )
            own = (reason, ALLOCATION_FAILED)
            if session is None or session.release_reason not in own or machine_id is None:
                await db.rollback()
                return None, found
            released_with = session.release_reason
            state = await ops.read_machine_state(db, machine_id)
            last = await ops.last_transition(db, machine_id)
            await db.rollback()
        if (
            state is None
            or state[0] != states.STOPPING
            or last is None
            or last[1:] != (states.STOPPING, f"session_released: {released_with}")
        ):
            return None, found
        return Claim(machine_id, states.STOPPING, state[1]), found

    async def _wait_for_machine_writers(self, machine_id: str) -> None:
        async with self.creation_sessions() as db:
            await ops.set_lock_timeout(db)
            await ops.wait_for_machine_writers(db, machine_id)
            await db.rollback()

    async def _return_started(self, claim: Claim, *, was_hot: bool = False) -> str | None:
        """Return a machine claimed and found started for a client that then
        disconnected, before its session was committed. A machine claimed
        from ``hot`` goes back to ``hot`` (``starting → hot``, guarded on the
        claim, unless the pool is paused). One a cold start claimed and
        started goes the way a failed allocation's machine goes, ``starting
        → stopping`` (guarded on the claim) and the release's stop, back to
        ``cold``. If the move cannot be made the machine stays ``starting``
        and the dead watcher reconciles it (Fly reports it started:
        ``hot``). Returns ``hot``, the stop's outcome, or None when nothing
        was moved. Never raises an ``Exception``."""
        to_state = states.HOT if was_hot else states.STOPPING
        try:
            async with asyncio.timeout(ORPHAN_ATTEMPT_SECONDS):
                async with self.creation_sessions() as db:
                    await ops.set_lock_timeout(db)
                    if was_hot and await ops.allocation_paused(db):
                        await db.rollback()
                        logger.info(
                            f"Machine {claim.machine_id} not returned to hot: the "
                            f"pool is paused"
                        )
                        return None
                    result = await ops.transition_machine(
                        db,
                        claim.machine_id,
                        to_state,
                        {claim.state},
                        expected_generation=claim.generation,
                        reason=CLIENT_GONE,
                    )
                    if not result.applied:
                        await db.rollback()
                        logger.info(
                            f"Machine {claim.machine_id} moved on before it could be "
                            f"returned (now {result.from_state}); leaving it alone"
                        )
                        return None
                    await db.commit()
        except Exception as e:
            logger.warning(
                f"Could not return machine {claim.machine_id} after its client "
                f"disconnected ({e!r}); it stays {claim.state} until the dead "
                f"watcher reconciles it"
            )
            return None
        if was_hot:
            logger.info(
                f"Machine {claim.machine_id}, claimed for a client that "
                f"disconnected, returned: hot"
            )
            return states.HOT
        outcome = await stop_claimed(
            self.session_factory,
            self.machine_svc,
            Claim(claim.machine_id, states.STOPPING, result.generation),
            reason=CLIENT_GONE,
            deadline=release_deadline(),
        )
        logger.info(
            f"Machine {claim.machine_id}, claimed for a client that disconnected, "
            f"returned: {outcome}"
        )
        return outcome

    async def _abandon(self, session_id: str, claim: Claim, expires_at: str) -> str:
        """End a session whose allocation failed, and release its machine
        through the normal release flow. If the claim was taken over,
        whoever took it has already ended the session and the release finds
        nothing to do.

        A lock wait that runs out is retried ``CLEANUP_ATTEMPTS`` times in
        all, pausing ``CLEANUP_PAUSE_SECONDS`` in between; any other error is
        not. Returns what actually happened, for the response: never that
        the session was ended unless it was."""
        error: Exception | None = None
        for attempt in range(1, CLEANUP_ATTEMPTS + 1):
            try:
                # One stop attempt: a machine that could not be made
                # routable usually means Fly is in trouble, and the 502
                # should not wait out the release's whole limit for it. The
                # dead watcher finishes a stop that did not take.
                result = await self.release_session(
                    session_id, reason=ALLOCATION_FAILED, stop_attempts=1
                )
            except LockBusy as e:
                if attempt < CLEANUP_ATTEMPTS:
                    await asyncio.sleep(CLEANUP_PAUSE_SECONDS)
                    continue
                error = e
            except Exception as e:
                error = e
            else:
                if result.outcome == RELEASED:
                    return "the session was ended" + {
                        COLD: " and its machine stopped",
                        STOPPING: "; its machine is stopping",
                        TAKEN_OVER: "; its machine was taken over before it was stopped",
                        STOPPED_TAKEN_OVER: "; its machine was stopped, then taken over",
                        UNCONFIRMED: "; its machine was stopped, but whether it was "
                        "marked cold could not be confirmed",
                        None: "; its machine had already moved on",
                    }.get(result.machine, "")
                if result.outcome == ALREADY_ENDED:
                    return f"the session had already been ended ({result.status})"
                return "the session no longer exists"
            break
        logger.error(
            f"Could not end session {session_id} on machine {claim.machine_id} "
            f"after its allocation failed ({error!r}); it stays live but "
            f"unreachable until it expires at {expires_at}"
        )
        return (
            f"the session could not be ended; it is unreachable and expires "
            f"at {expires_at}"
        )

    @staticmethod
    def _view(session) -> dict:
        """The response for a session just inserted, as plain values."""
        return {
            "id": session.id,
            "status": "live",
            "machine_id": session.machine_id,
            "websocket_url": session.websocket_url,
            "viewer_url": session.viewer_url,
            "proxy_url": session.proxy_url,
            "ttl": session.ttl,
            "created_at": session.created_at.isoformat(),
            "expires_at": session.expires_at.isoformat(),
        }

    async def _insert_session(self, db, session_id, machine_id, api_key, ttl, urls) -> dict:
        session = await ops.insert_live_session(
            db, session_id, machine_id, api_key=api_key, ttl=ttl, **urls
        )
        await ops.record_pool_event(
            db,
            event_type="session_created",
            machine_id=machine_id,
            session_id=session_id,
            details=f"ttl={ttl}",
        )
        return self._view(session)

    async def _assign_hot(
        self, creation: _Creation, api_key, ttl, urls, tried: list[str]
    ) -> tuple[Claim, dict] | None:
        """The hot path: up to ``HOT_CLAIM_ATTEMPTS`` hot machines, never the
        same one twice, each in three phases (see ``create_session``).
        Returns None when no hot machine could be handed out; ``tried``
        collects the machines claimed. A client that has gone by the commit
        gets nothing: the session is rolled back, and the machine returned
        to ``hot``."""
        session_id = creation.session_id
        for attempt in range(HOT_CLAIM_ATTEMPTS):
            if attempt and not _room_for(
                creation, HOT_ATTEMPT_SECONDS + COLD_ATTEMPT_SECONDS
            ):
                logger.warning(
                    f"Session {session_id}: no time left for another hot machine "
                    f"before a cold start; going on to the cold path"
                )
                return None
            claim = await _rollback_on_lock_timeout(
                self._claim_hot(tried), _CLAIMED_THEN_BUSY if tried else None
            )
            if claim is None:
                return None
            tried.append(claim.machine_id)

            # Phase 2: is it really running? No transaction is open.
            seen, state = await self._check_hot(claim)
            if seen != _HOT_STARTED:
                await _rollback_on_lock_timeout(
                    self._skip_hot(claim, seen, state), _CLAIMED_THEN_BUSY
                )
                if seen not in (_HOT_STOPPED, _HOT_GONE, _HOT_UNHEALTHY, _HOT_NOT_READY):
                    # Fly's answer was not definite (a failed or timed out
                    # read, often one of a burst): no more hot claims.
                    return None
                continue

            async def write(db, result, machine_id=claim.machine_id):
                view = await self._insert_session(
                    db, session_id, machine_id, api_key, ttl, urls
                )
                # Immediately before the commit that makes the session live.
                # Raising rolls the whole write back.
                if await creation.client_gone():
                    raise ClientGone(
                        f"The client disconnected before session {session_id} was "
                        f"committed; nothing was created"
                    )
                creation.committing(machine_id)
                return view

            # Phase 3: starting → assigned with the session, guarded.
            try:
                assigned = await _rollback_on_lock_timeout(
                    commit_started(
                        self.creation_sessions,
                        claim,
                        states.ASSIGNED,
                        reason="session_claim",
                        session_id=session_id,
                        write_with=write,
                    ),
                    _CLAIMED_THEN_BUSY,
                )
            except ClientGone:
                logger.info(
                    f"Session {session_id}: the client disconnected before the "
                    f"commit; nothing committed, and machine {claim.machine_id} "
                    f"is returned to hot"
                )
                _spawn(
                    self._return_started(claim, was_hot=True),
                    name=f"return machine {claim.machine_id}",
                )
                raise
            if not assigned.result.applied:
                logger.warning(
                    f"Machine {claim.machine_id} changed state while it was checked "
                    f"(now {assigned.result.from_state}); trying the next one"
                )
                continue
            creation.committed()
            return (
                Claim(claim.machine_id, states.ASSIGNED, assigned.result.generation),
                assigned.written,
            )
        return None

    async def _claim_hot(self, exclude: list[str]) -> Claim | None:
        """Phase 1 of the hot path: ``hot → starting``, committed. The
        machine is in flight while it is checked, so no other picker takes
        it, and the dead watcher recovers it if this request dies."""
        async with self.creation_sessions() as db:
            await ops.set_lock_timeout(db)
            if await ops.allocation_paused(db):
                await db.rollback()
                raise PoolPaused()
            claimed = await ops.claim_hot_machine(
                db, to_state=states.STARTING, exclude=exclude, reason="session_hot_check"
            )
            if claimed is None:
                await db.rollback()
                return None
            claim = Claim(claimed.machine.id, states.STARTING, claimed.generation)
            await db.commit()
        return claim

    async def _check_hot(self, claim: Claim) -> tuple[str, str | None]:
        """Phase 2 of the hot path: read the machine from Fly, once, within
        ``HOT_CHECK_SECONDS``; if Fly reports it started and it is not
        skipped for a critical check, probe its browser
        (``_probe_hot``). Reads only: nothing changes on Fly and no
        transaction is open. Returns what it found and the state Fly
        reported."""
        try:
            async with asyncio.timeout(HOT_CHECK_SECONDS):
                fresh = await self.machine_svc.find_machine(claim.machine_id)
        except Exception as e:
            return _HOT_UNREADABLE, repr(e)
        if fresh is None:
            return _HOT_GONE, "missing"
        state = fresh.get("state")
        if state == "started":
            if _unhealthy_past_grace(fresh):
                return _HOT_UNHEALTHY, "started, health check critical"
            if not await self._probe_hot(claim):
                return _HOT_NOT_READY, "started, browser not taking a WebSocket"
            return _HOT_STARTED, state
        if state == "destroyed":
            return _HOT_GONE, state
        if state == "stopped":
            return _HOT_STOPPED, state
        return _HOT_OTHER, state

    async def _probe_look(self, machine_id: str) -> bool | None:
        """One look of the hot probe, within ``HOT_PROBE_SECONDS``: True
        ready, False not ready (a definite answer: a non-zero exit, or the
        probe's own 408), None when it says nothing (``ReadinessUnknown``, a
        transport error, the look running out of time)."""
        try:
            async with asyncio.timeout(HOT_PROBE_SECONDS):
                return await self.machine_svc.browser_ready(machine_id)
        except Exception as e:
            logger.warning(
                f"Hot machine {machine_id}: readiness probe could not be judged "
                f"({e!r})"
            )
            return None

    async def _probe_hot(self, claim: Claim) -> bool:
        """Whether a hot machine Fly reports started may be handed out: False
        only when the readiness probe says "not ready" on two looks,
        ``HOT_RECHECK_PAUSE_SECONDS`` apart. Ready on either look: True. An
        answer that says nothing fails open: True, with a warning (see
        ``HOT_PROBE_SECONDS``)."""
        machine_id = claim.machine_id
        for look in (1, 2):
            if look == 2:
                await asyncio.sleep(HOT_RECHECK_PAUSE_SECONDS)
            ready = await self._probe_look(machine_id)
            if ready is True:
                if look == 2:
                    logger.info(f"Hot machine {machine_id}: ready on the second look")
                return True
            if ready is None:
                logger.warning(
                    f"Hot machine {machine_id}: its browser's readiness is unknown; "
                    f"handing it out on Fly's started (fail open)"
                )
                return True
        return False

    async def _skip_hot(self, claim: Claim, seen: str, state: str | None) -> None:
        """Phase 3 of a hot claim whose machine is not handed out.
        ``stopped``: ``starting → cold``. Gone (404, ``destroyed``):
        ``destroyed``, as the dead watcher finalises a machine gone from Fly.
        Unhealthy (a check critical past the boot grace): ``starting →
        destroy_queue`` (``health_check_failed``), as
        the dead watcher would; the read in hand already proves it. Not
        ready (the readiness probe said so on two looks): ``starting →
        destroy_queue`` (``hot_not_ready``). Each is
        guarded on the claim's generation, in its own transaction. A read
        that failed, or any other state: nothing is written, and the machine
        stays ``starting`` until the dead watcher reconciles it past its
        deadline, as after a failed start. Logged either way."""
        machine_id = claim.machine_id
        if seen not in (_HOT_STOPPED, _HOT_GONE, _HOT_UNHEALTHY, _HOT_NOT_READY):
            logger.warning(
                f"Hot machine {machine_id} not handed out: Fly "
                + (f"could not be read ({state})" if seen == _HOT_UNREADABLE else f"says {state}")
                + "; it stays starting until the dead watcher reconciles it, and "
                f"the allocation goes on to the cold path"
            )
            return
        async with self.creation_sessions() as db:
            await ops.set_lock_timeout(db)
            guard = dict(expected_generation=claim.generation, session_id=None)
            if seen == _HOT_STOPPED:
                result = await ops.transition_machine(
                    db,
                    machine_id,
                    states.COLD,
                    {states.STARTING},
                    reason="hot_check_stopped",
                    **guard,
                )
                event, details = "machine_state_reconciled", "hot->cold (Fly says stopped)"
            elif seen == _HOT_UNHEALTHY:
                result = await ops.transition_machine(
                    db,
                    machine_id,
                    states.DESTROY_QUEUE,
                    {states.STARTING},
                    reason="health_check_failed",
                    **guard,
                )
                event, details = "machine_unhealthy", f"hot claim: {state}"
            elif seen == _HOT_NOT_READY:
                result = await ops.transition_machine(
                    db,
                    machine_id,
                    states.DESTROY_QUEUE,
                    {states.STARTING},
                    reason="hot_not_ready",
                    **guard,
                )
                event, details = "machine_unhealthy", f"hot claim: {state}"
            else:
                result = await ops.finalize_destroyed(
                    db,
                    machine_id,
                    {states.STARTING},
                    reason=("missing_from_fly_api" if state == "missing" else "destroyed_on_fly"),
                    **guard,
                )
                event, details = "machine_lost", f"Machine {state} on Fly (was hot)"
            if not result.applied:
                await db.rollback()
                logger.warning(
                    f"Hot machine {machine_id} not handed out (Fly says {state}), and "
                    f"it moved on meanwhile (now {result.from_state}); trying the "
                    f"next one"
                )
                return
            await ops.record_pool_event(
                db, event_type=event, machine_id=machine_id, details=details
            )
            await db.commit()
        logger.warning(
            f"Hot machine {machine_id} not handed out: Fly says {state}; it is now "
            f"{result.to_state}, and the next machine is tried"
        )

    async def _claim_cold(self, exclude: list[str]) -> tuple[Claim, str] | None:
        """Phase 1 of a cold start: ``cold → starting``, committed."""
        async with self.creation_sessions() as db:
            await ops.set_lock_timeout(db)
            if await ops.allocation_paused(db):
                await db.rollback()
                raise PoolPaused()
            claimed = await ops.claim_cold_machine(
                db, exclude=exclude, reason="session_cold_start"
            )
            if claimed is None:
                await db.rollback()
                return None
            claim = Claim(claimed.machine.id, states.STARTING, claimed.generation)
            region = claimed.machine.region
            await db.commit()
        return claim, region

    async def _assign_cold(
        self, creation: _Creation, api_key, ttl, urls, *, claimed_before: bool = False
    ) -> tuple[Claim, dict]:
        session_id = creation.session_id
        tried: list[str] = []
        last_error: str | None = None
        for attempt in range(COLD_START_ATTEMPTS):
            if attempt and not _room_for(creation, COLD_ATTEMPT_SECONDS):
                last_error = (
                    f"no time left for another cold start after {tried} "
                    f"(last: {last_error})"
                )
                logger.warning(f"Session {session_id}: {last_error}")
                break
            # Nothing has changed until a first machine is claimed (here, or
            # by the hot path before).
            claimed = await _rollback_on_lock_timeout(
                self._claim_cold(tried),
                _STARTED_THEN_BUSY
                if tried
                else (_CLAIMED_THEN_BUSY if claimed_before else None),
            )
            if claimed is None:
                break
            claim, region = claimed
            tried.append(claim.machine_id)
            start_requested = datetime.utcnow()
            loop = asyncio.get_running_loop()
            began = loop.time()

            async def write(db, result, machine_id=claim.machine_id, region=region):
                view = await self._insert_session(
                    db, session_id, machine_id, api_key, ttl, urls
                )
                elapsed_ms = int((loop.time() - began) * 1000)
                await ops.record_boot_metric(
                    db,
                    machine_id,
                    region,
                    start_requested_at=start_requested,
                    started_at=start_requested + timedelta(milliseconds=elapsed_ms),
                    total_ms=elapsed_ms,
                )
                # Immediately before the commit that makes the session live.
                # Raising rolls the whole write back.
                if await creation.client_gone():
                    raise ClientGone(
                        f"The client disconnected before session {session_id} was "
                        f"committed; nothing was created"
                    )
                creation.committing(machine_id)
                return view

            # Only the Fly phase moves on to another machine. A database
            # error, in a re-check or in a commit, aborts the request.
            try:
                started = await _rollback_on_lock_timeout(
                    start_claimed(
                        self.creation_sessions,
                        self.machine_svc,
                        claim,
                        states.ASSIGNED,
                        reason="session_claim",
                        session_id=session_id,
                        write_with=write,
                    ),
                    _STARTED_THEN_BUSY,
                )
            except ClientGone:
                logger.info(
                    f"Session {session_id}: the client disconnected before the "
                    f"commit; nothing committed, and machine {claim.machine_id}, "
                    f"started for it, is returned"
                )
                _spawn(
                    self._return_started(claim),
                    name=f"return machine {claim.machine_id}",
                )
                raise
            except FlyCallFailed as e:
                # A browser that never became ready
                # (phases.BrowserUnhealthy) is a failed start too.
                last_error = f"Failed to start cold machine {claim.machine_id}: {e}"
                logger.error(f"{last_error}; it stays starting for the dead watcher")
                continue
            if started is None:
                last_error = f"Machine {claim.machine_id} was taken over before its start"
                logger.warning(last_error)
                continue
            if not started.result.applied:
                last_error = (
                    f"Machine {claim.machine_id} changed state while starting "
                    f"(now {started.result.from_state})"
                )
                logger.warning(last_error)
                continue
            creation.committed()
            return (
                Claim(claim.machine_id, states.ASSIGNED, started.result.generation),
                started.written,
            )

        if last_error:
            # Each attempt's error was logged as it happened; this is the
            # summary. The client is told the outcome only.
            logger.warning(
                f"No machine for a session: cold machines {tried} all failed; "
                f"last: {last_error}"
            )
            raise NoMachines("No machines available (hot=0, cold exhausted)")
        raise NoMachines("No machines available in pool")

    # --- Release ---

    async def begin_release(
        self,
        session_id: str,
        reason: str,
        *,
        expired_only: bool = False,
        sessions: SessionFactory | None = None,
    ) -> ReleaseStart:
        """Phase 1 of a release, in one transaction.

        Locks the session row and requires it ``live`` (and, with
        ``expired_only``, past ``expires_at`` by the database clock read
        under the lock, so an extend that committed meanwhile wins). Ends it
        as ``released`` with ``reason`` and records one ``session_released``
        event. If its machine is ``assigned`` and bound to this exact
        session, moves it ``assigned → stopping`` with the link cleared, in
        one guarded write; a stale binding ends the session and leaves the
        machine alone. A session that is not live is left as it is.

        ``sessions`` is the factory its transaction comes from
        (``session_factory`` by default).
        """
        return await _rollback_on_lock_timeout(
            self._begin_release(session_id, reason, expired_only, sessions)
        )

    async def _begin_release(
        self, session_id, reason, expired_only, sessions=None
    ) -> ReleaseStart:
        async with (sessions or self.session_factory)() as db:
            await ops.set_lock_timeout(db)
            session = await ops.lock_session(db, session_id)
            if session is None:
                await db.rollback()
                return ReleaseStart(NOT_FOUND)
            if session.status != "live":
                status = session.status
                await db.rollback()
                return ReleaseStart(ALREADY_ENDED, status=status)
            if expired_only and not ops.is_expired(session, await ops.db_utc_now(db)):
                await db.rollback()
                return ReleaseStart(NOT_EXPIRED)
            machine_id = session.machine_id

            await ops.end_session(db, session_id, "released", reason)
            claim = None
            if machine_id:
                claim = await self._claim_bound_machine(db, machine_id, session_id, reason)
            await ops.record_pool_event(
                db,
                event_type="session_released",
                machine_id=machine_id,
                session_id=session_id,
                details=reason,
            )
            await db.commit()
        return ReleaseStart(RELEASED, claim=claim)

    @staticmethod
    async def _claim_bound_machine(db, machine_id, session_id, reason) -> Claim | None:
        """``assigned → stopping`` with the link cleared, only if the machine
        is bound to ``session_id``. The guard is the generation read with the
        binding: the link changes only with a transition, so the move applies
        only while the binding is the one read."""
        binding = await ops.read_machine_binding(db, machine_id)
        if binding is None or not (
            binding.pool == states.ASSIGNED and binding.session_id == session_id
        ):
            logger.info(
                f"Session {session_id}: machine {machine_id} is no longer bound to "
                f"it ({binding.pool if binding else 'missing'}); leaving the machine alone"
            )
            return None
        result = await ops.transition_machine(
            db,
            machine_id,
            states.STOPPING,
            {states.ASSIGNED},
            expected_generation=binding.generation,
            reason=f"session_released: {reason}",
            session_id=None,
        )
        if not result.applied:
            logger.info(
                f"Session {session_id}: machine {machine_id} moved on "
                f"(now {result.from_state}); leaving it alone"
            )
            return None
        return Claim(machine_id, states.STOPPING, result.generation)

    async def finish_release(
        self,
        claim: Claim,
        reason: str,
        deadline: float | None = None,
        *,
        is_leader: LeaderCheck | None = None,
        max_attempts: int | None = None,
    ) -> str:
        """Phases 2 and 3 of a release: cordon, stop, poll (the stop retried
        until Fly reports the machine stopped), ``stopping → cold``, all
        within ``deadline`` (``RELEASE_LIMIT_SECONDS`` from now by default).
        Returns a ``machine_flows`` stop outcome; never raises an
        ``Exception``.

        ``is_leader`` is passed only by the TTL enforcer, a worker: its stops
        are sent only while this process leads (``stop_claimed``). A request
        (``release_session``) never passes it. ``max_attempts`` caps the
        stops sent (None: retried until the limit)."""
        return await stop_claimed(
            self.session_factory,
            self.machine_svc,
            claim,
            reason=f"session_released: {reason}",
            deadline=deadline,
            is_leader=is_leader,
            max_attempts=max_attempts,
        )

    async def release_session(
        self,
        session_id: str,
        reason: str = "user_release",
        *,
        stop_attempts: int | None = None,
    ) -> ReleaseResult:
        """Release a session synchronously: returns once its machine is
        confirmed stopped and ``cold``, or once ``RELEASE_LIMIT_SECONDS``
        have passed since phase 1 committed, the stop having been retried
        until then (the machine then stays ``stopping`` for the dead
        watcher, and ``ReleaseResult.stop_confirmed`` is False). Either way
        the session ended at phase 1, and nothing after phase 1 raises: the
        result reports it released. ``stop_attempts`` caps the stops sent
        (a failed allocation's clean-up sends one)."""
        start = await self.begin_release(session_id, reason)
        if start.outcome != RELEASED:
            return ReleaseResult(start.outcome, status=start.status)
        deadline = release_deadline()
        machine = None
        if start.claim is not None:
            machine = await self.finish_release(
                start.claim, reason, deadline, max_attempts=stop_attempts
            )
        return ReleaseResult(RELEASED, machine=machine)

    # --- Extension ---

    async def extend_session(self, session_id: str, extend_by: int) -> dict:
        """Extend a live session's TTL, under the same session row lock as
        release, so it cannot interleave with the TTL enforcer. A session
        past ``expires_at`` (database clock) cannot be extended: expiry is
        final at that instant. Nor can one whose machine is not assigned to
        exactly it. Committed before it returns."""
        return await _rollback_on_lock_timeout(self._extend(session_id, extend_by))

    async def _extend(self, session_id: str, extend_by: int) -> dict:
        async with self.session_factory() as db:
            await ops.set_lock_timeout(db)
            session = await ops.lock_session(db, session_id)
            if not session or session.status != "live":
                await db.rollback()
                raise ExtendRefused("session_not_live", "Session not found or not live")
            if not session.expires_at:
                await db.rollback()
                raise ExtendRefused("session_no_expiry", "Session has no expiration")
            if ops.is_expired(session, await ops.db_utc_now(db)):
                await db.rollback()
                raise ExtendRefused("session_expired", "Session has expired")
            # A session without its machine bound to it exactly cannot be
            # reached (resolve refuses it), and the dead watcher ends it.
            if not await ops.is_exactly_bound(db, session):
                await db.rollback()
                raise ExtendRefused(
                    "session_not_attached", "Session is not attached to a machine"
                )

            old_expires = session.expires_at
            new_expires = old_expires + timedelta(seconds=extend_by)
            if session.started_at:
                total_ttl = (new_expires - session.started_at).total_seconds()
                if total_ttl > settings.max_session_ttl:
                    await db.rollback()
                    raise ExtendRefused(
                        "ttl_limit_exceeded",
                        f"Total TTL would exceed max of {settings.max_session_ttl}s",
                    )

            session.expires_at = new_expires
            session.ttl = session.ttl + extend_by
            new_ttl = session.ttl
            await ops.create_session_extension(
                db, session_id, extend_by, old_expires, new_expires
            )
            await db.commit()

        return {
            "id": session_id,
            "new_expires_at": new_expires.isoformat(),
            "ttl": new_ttl,
        }

    # --- Admin machine actions ---

    async def admin_stop_machine(self, machine_id: str) -> str:
        """Stop a ``hot`` or ``assigned`` machine; any other state is
        refused with ``WrongState`` before any Fly call.

        For an assigned machine this is the release flow keyed by the
        machine: its bound live session is ended (``admin_stop``) in the
        same transaction as ``assigned → stopping``. A hot machine goes
        ``hot → stopping``. Then the release's phases 2 and 3. Returns the
        stop outcome (``cold`` or ``stopping``, or ``taken_over``).
        """
        claim = await _rollback_on_lock_timeout(self._claim_stop(machine_id))
        return await stop_claimed(
            self.session_factory,
            self.machine_svc,
            claim,
            reason="admin_stop",
            deadline=release_deadline(),
        )

    async def _claim_stop(self, machine_id: str) -> Claim:
        async with self.session_factory() as db:
            await ops.set_lock_timeout(db)
            binding = await ops.read_machine_binding(db, machine_id)
            if binding is None:
                await db.rollback()
                raise MachineNotFound(machine_id)
            if binding.pool not in ADMIN_STOP_FROM:
                await db.rollback()
                raise WrongState(machine_id, binding.pool, ADMIN_STOP_FROM)
            session_id = await self._lock_bound_session(db, machine_id, binding)
            result = await ops.transition_machine(
                db,
                machine_id,
                states.STOPPING,
                {binding.pool},
                expected_generation=binding.generation,
                reason="admin_stop",
                session_id=None,
            )
            if not result.applied:
                await db.rollback()
                raise WrongState(machine_id, result.from_state, ADMIN_STOP_FROM)
            if session_id is not None:
                await self._end_bound_session(db, session_id, machine_id, "admin_stop")
            await db.commit()
        return Claim(machine_id, states.STOPPING, result.generation)

    @staticmethod
    async def _lock_bound_session(db, machine_id, binding) -> str | None:
        """Lock the session the machine is linked to (lock order: session
        before machine) and return its ID if it is live and bound to this
        machine."""
        if not binding.session_id:
            return None
        session = await ops.lock_session(db, binding.session_id)
        if session is None or not (
            session.status == "live" and session.machine_id == machine_id
        ):
            return None
        return session.id

    @staticmethod
    async def _end_bound_session(db, session_id, machine_id, reason) -> None:
        if await ops.end_session(db, session_id, "released", reason):
            await ops.record_pool_event(
                db,
                event_type="session_released",
                machine_id=machine_id,
                session_id=session_id,
                details=reason,
            )

    async def admin_start_machine(self, machine_id: str) -> None:
        """Start a ``cold`` machine and make it ``hot``, with the warm-up
        helper; any other state is refused with ``WrongState`` before any Fly
        call, and a paused pool with ``PoolPaused``. Like a warm-up, it
        answers only once the machine's browser is ready (up to
        ``phases.BROWSER_HEALTH_SECONDS``). A failed start, or a browser that
        is never ready, raises ``StartFailed`` and leaves the machine
        ``starting``."""
        claim = await _rollback_on_lock_timeout(self._claim_start(machine_id))
        try:
            started = await _rollback_on_lock_timeout(
                start_claimed(
                    self.session_factory,
                    self.machine_svc,
                    claim,
                    states.HOT,
                    reason="admin_start",
                ),
                "Timed out waiting for a database lock after the machine was "
                "started; it is left starting for the dead watcher to recover",
            )
        except FlyCallFailed as e:
            raise StartFailed(
                f"Failed to start machine {machine_id}; it stays starting "
                f"until the dead watcher reconciles it"
            ) from e
        if started is None:
            raise WrongState(machine_id, "taken over before its start", ADMIN_START_FROM)
        if not started.result.applied:
            raise WrongState(machine_id, started.result.from_state, ADMIN_START_FROM)

    async def _claim_start(self, machine_id: str) -> Claim:
        async with self.session_factory() as db:
            await ops.set_lock_timeout(db)
            if await ops.allocation_paused(db):
                await db.rollback()
                raise PoolPaused()
            binding = await ops.read_machine_binding(db, machine_id)
            if binding is None:
                await db.rollback()
                raise MachineNotFound(machine_id)
            if binding.pool not in ADMIN_START_FROM:
                await db.rollback()
                raise WrongState(machine_id, binding.pool, ADMIN_START_FROM)
            result = await ops.transition_machine(
                db,
                machine_id,
                states.STARTING,
                ADMIN_START_FROM,
                expected_generation=binding.generation,
                reason="admin_start",
            )
            if not result.applied:
                await db.rollback()
                raise WrongState(machine_id, result.from_state, ADMIN_START_FROM)
            await db.commit()
        return Claim(machine_id, states.STARTING, result.generation)

    async def admin_destroy_machine(self, machine_id: str) -> None:
        """Queue a machine for the destroy processor, in one transaction and
        with no Fly call. Its bound live session, if any, is locked first
        and ended (``admin_destroy``); the machine moves to
        ``destroy_queue`` with its link cleared, guarded on the generation
        read. Never through ``cold``. States on the destroy path are refused
        with ``WrongState``."""
        await _rollback_on_lock_timeout(self._destroy(machine_id))

    async def _destroy(self, machine_id: str) -> None:
        async with self.session_factory() as db:
            await ops.set_lock_timeout(db)
            binding = await ops.read_machine_binding(db, machine_id)
            if binding is None:
                await db.rollback()
                raise MachineNotFound(machine_id)
            if binding.pool not in ADMIN_DESTROY_FROM:
                await db.rollback()
                raise WrongState(machine_id, binding.pool, ADMIN_DESTROY_FROM)
            session_id = await self._lock_bound_session(db, machine_id, binding)
            result = await ops.transition_machine(
                db,
                machine_id,
                states.DESTROY_QUEUE,
                {binding.pool},
                expected_generation=binding.generation,
                reason="admin_destroy",
                session_id=None,
            )
            if not result.applied:
                await db.rollback()
                raise WrongState(machine_id, result.from_state, ADMIN_DESTROY_FROM)
            if session_id is not None:
                await self._end_bound_session(db, session_id, machine_id, "admin_destroy")
            await db.commit()

