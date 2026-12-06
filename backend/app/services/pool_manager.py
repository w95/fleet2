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
"""

import asyncio
import logging
import secrets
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
    register_traffic,
    release_deadline,
    start_claimed,
    stop_claimed,
    stop_confirmed,
)
from app.services.machine_service import MachineService
from app.services.proxy_service import ProxyService
from app.services.session_service import SessionService
from app.workers.phases import Claim, FlyCallFailed, LeaderCheck, SessionFactory

logger = logging.getLogger(__name__)

SESSION_ROUTING_NOT_CONFIGURED = (
    "Session routing is not configured: BROWSER_PROXY_DOMAIN must be set "
    "when running on Fly"
)


class RoutingNotConfigured(RuntimeError):
    """Session creation is refused: no proxy domain on Fly."""

    def __init__(self) -> None:
        super().__init__(SESSION_ROUTING_NOT_CONFIGURED)

# Cold machines a session request tries before it gives up.
COLD_START_ATTEMPTS = 3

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
            "viewer_url": f"{proxy_url}/viewer",
            "proxy_url": proxy_url,
        }

    async def create_session(
        self,
        ttl: int | None = None,
        api_key: str | None = None,
        region: str | None = None,
    ) -> dict:
        """Allocate a machine and create a live session on it.

        1. Hot path: one transaction claims a ``hot`` machine (``hot →
           assigned``, linked to the session) and inserts the session
           ``live``.
        2. Otherwise the cold path: up to ``COLD_START_ATTEMPTS`` cold
           machines, never the same one twice. Each is claimed (``cold →
           starting``) and committed, started and waited for within the
           claim's deadline, then one transaction moves it ``starting →
           assigned`` (guarded on the claim's generation) and inserts the
           session. Only a failed Fly start or wait, or a claim taken over,
           moves on to the next machine; that machine stays ``starting``
           for the dead watcher. A database error aborts the request.
        3. After the commit: uncordon, retried up to three times, each
           attempt re-checked against the assignment; then the session
           metadata, best effort. If the machine cannot be made routable
           (a cordoned machine is unreachable even when pinned by ID), the
           allocation has failed: the session is ended and the machine
           released through the release flow, and ``AllocationFailed`` is
           raised (502). The session is never handed out.

        Every transaction that adds the session takes the ``pool_config``
        row shared and refuses with ``PoolPaused`` if the pool is paused.

        Raises ``RuntimeError`` subclasses for answers the API maps to 503:
        no proxy domain, ``PoolPaused``, ``NoMachines``, ``LockBusy``; and
        ``AllocationFailed`` (502).
        """
        # Refuse before claiming anything: without a proxy domain there is no
        # per-session URL to hand out (see Settings.session_routing_configured).
        if not settings.session_routing_configured:
            raise RoutingNotConfigured()

        ttl = ttl or settings.default_session_ttl
        # The session ID is the only credential the proxy checks, so it must
        # be unguessable. Lowercase hex keeps it a valid DNS label.
        session_id = secrets.token_hex(16)
        urls = self._session_urls(session_id)

        allocated = await _rollback_on_lock_timeout(
            self._assign_hot(session_id, api_key, ttl, urls)
        )
        if allocated is None:
            allocated = await self._assign_cold(session_id, api_key, ttl, urls)
        claim, view = allocated

        registered = await register_traffic(
            self.session_factory, self.proxy_svc, claim, session_id
        )
        if registered == READY:
            return view
        why = (
            "was taken over before the session could be handed out"
            if registered == TAKEN_OVER
            else "could not be made routable"
        )
        ended = await self._abandon(session_id, claim, view["expires_at"])
        raise AllocationFailed(f"Machine {claim.machine_id} {why}; {ended}")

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
                    session_id, reason="allocation_failed", stop_attempts=1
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

    async def _assign_hot(self, session_id, api_key, ttl, urls) -> tuple[Claim, dict] | None:
        """The hot path, in one transaction. None when no hot machine is
        free."""
        async with self.session_factory() as db:
            await ops.set_lock_timeout(db)
            if await ops.allocation_paused(db):
                await db.rollback()
                raise PoolPaused()
            claimed = await ops.claim_hot_machine(
                db, reason="session_claim", session_id=session_id
            )
            if claimed is None:
                await db.rollback()
                return None
            machine_id = claimed.machine.id
            view = await self._insert_session(db, session_id, machine_id, api_key, ttl, urls)
            await db.commit()
        return Claim(machine_id, states.ASSIGNED, claimed.generation), view

    async def _claim_cold(self, exclude: list[str]) -> tuple[Claim, str] | None:
        """Phase 1 of a cold start: ``cold → starting``, committed."""
        async with self.session_factory() as db:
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

    async def _assign_cold(self, session_id, api_key, ttl, urls) -> tuple[Claim, dict]:
        tried: list[str] = []
        last_error: str | None = None
        for _attempt in range(COLD_START_ATTEMPTS):
            # Nothing has changed until a first machine is claimed.
            claimed = await _rollback_on_lock_timeout(
                self._claim_cold(tried), _STARTED_THEN_BUSY if tried else None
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
                return view

            # Only the Fly phase moves on to another machine. A database
            # error, in a re-check or in a commit, aborts the request.
            try:
                started = await _rollback_on_lock_timeout(
                    start_claimed(
                        self.session_factory,
                        self.machine_svc,
                        claim,
                        states.ASSIGNED,
                        reason="session_claim",
                        session_id=session_id,
                        write_with=write,
                    ),
                    _STARTED_THEN_BUSY,
                )
            except FlyCallFailed as e:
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
        self, session_id: str, reason: str, *, expired_only: bool = False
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
        """
        return await _rollback_on_lock_timeout(
            self._begin_release(session_id, reason, expired_only)
        )

    async def _begin_release(self, session_id, reason, expired_only) -> ReleaseStart:
        async with self.session_factory() as db:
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
        call, and a paused pool with ``PoolPaused``. A failed start raises
        ``StartFailed`` and leaves the machine ``starting``."""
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

