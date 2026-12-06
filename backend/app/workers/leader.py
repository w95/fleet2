"""Worker leadership: only the process holding the ``workers`` lease runs the
background workers.

Every Fly mutation a worker makes is already claimed in the database and
re-checked immediately before it is sent (``app.workers.phases``), so safety
does not depend on this lease. The lease stops duplicate work: two
replenishers counting the pool and both creating machines, two watchers
reading Fly for the same repairs. That decides the rule for uncertainty: a
process that is not sure it leads does nothing. Doing nothing is always safe,
and the work is picked up as soon as someone holds the lease.

The lease is one row of ``worker_leases``, named ``workers``:

* **Acquire and renew** are one statement (``operations.acquire_lease``):
  insert the row, or update it when it has expired or is already ours, and
  learn from the statement itself whether we hold it. Every comparison of
  ``expires_at``, and the new expiry, use the database clock.
* **Local validity.** After an attempt whose statement said "held" and whose
  commit succeeded, the process leads until a local monotonic deadline: the
  instant the attempt began (taken before the connection is checked out, so
  no later than the statement is sent) plus ``LEASE_SECONDS`` minus
  ``SAFETY_MARGIN_SECONDS``. A slow answer therefore shortens leadership; it
  never extends it. The row itself expires ``LEASE_SECONDS`` after the
  database ran the statement, which is later, so the local deadline always
  falls at least the margin before anyone else can take the row. An
  unexpired row does not by itself make a process leader: only a confirmed
  attempt does.
* **Three outcomes per attempt.** Held (statement and commit succeeded): the
  deadline moves. Not held (the statement returned no row: another process
  holds an unexpired lease): leadership ends at once, before the transaction
  is ended, so nothing that happens while it is ended can keep it. Unknown
  (an error, a timeout, a lock wait that ran out, or a commit that did not
  confirm): the deadline is left exactly as it was, so the process leads
  until it passes and then stops, unless a later attempt succeeds first.
* **Epochs.** Each time the process goes from not leading to leading, its
  epoch is incremented. A worker cycle takes a check bound to the epoch it
  began in (``begin_cycle``), so a cycle that outlives a lapse, however
  short, stops at its next gate even after leadership has been regained:
  what it counted before the lapse may no longer be true. The epoch is local
  to the process; it is not a fencing token.
* **Back-off after an unconfirmed write.** An attempt whose statement may
  have written the row without the process learning so (a commit that did
  not confirm, a statement cut off in flight) can leave the row extended
  while the local deadline runs out, and no one else could take it. So once
  the process does not lead, it writes nothing to the row until
  ``HOLD_OFF_SECONDS`` after the end of such an attempt: whatever it wrote
  has expired by then, with a full interval left for a healthy process to
  take the row. A process still within its deadline renews as usual. A
  statement the server refused, or a failure before the statement was sent,
  wrote nothing and needs no back-off.
* **Bounded, clean-up included.** Each attempt and the release run in a
  transaction of their own, with a statement and lock timeout
  (``LEASE_DB_TIMEOUT``) and ``idle_in_transaction_session_timeout``
  (``LEASE_IDLE_TIMEOUT``, so the server ends a transaction whose client has
  gone between the statement and the commit), and an application budget
  (``LEASE_CALL_SECONDS``) that covers closing the session too: the last
  ``CLEANUP_RESERVE_SECONDS`` of it are kept for the close, and a close that
  overruns has its connection terminated and is not waited for beyond the
  budget. The lease row is never read or written in a
  transaction that touches ``pool_config``, a session or a machine.
* **Renewal** is attempted every ``RENEW_INTERVAL_SECONDS``, by leaders and
  non-leaders alike, so a non-leader takes over after a clean release or
  after expiry, normally within one interval of it.
* **Shutdown** (``stop``): no worker cycle is admitted from the first step,
  the renewal task is cancelled and joined, then the row is deleted only if
  this process still holds it, so a process that has lost the lease cannot
  release another's. Attempts and the release are serialised, so no attempt
  can write the row after the release. Best effort and bounded; if it fails,
  the lease expires within ``LEASE_SECONDS``.

``is_leader()`` reads only the local state: no I/O, cannot fail.
"""

import asyncio
import logging
import os
import secrets
import socket
import time
from collections.abc import Awaitable, Callable

from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import engine as db_engine
from app.db.operations import (
    acquire_lease,
    release_lease,
    set_idle_in_transaction_timeout,
    set_lock_timeout,
    set_statement_timeout,
)
from app.workers.phases import LeaderCheck, SessionFactory

logger = logging.getLogger(__name__)

LEASE_NAME = "workers"

# How long a lease lasts after each successful acquire or renew, by the
# database clock.
LEASE_SECONDS = 30

# How often every process attempts to acquire or renew.
RENEW_INTERVAL_SECONDS = 10

# Taken off the local deadline, so the process stops leading before the row
# can expire for anyone else.
SAFETY_MARGIN_SECONDS = 5

# Bounds on one lease transaction: in the database (statement and lock
# waits; a transaction left idle by its client) and, around the whole
# attempt including the session's close, in the application.
LEASE_DB_TIMEOUT = "2s"
LEASE_IDLE_TIMEOUT = "5s"
LEASE_CALL_SECONDS = 3.0

# The same bound for the release at shutdown.
RELEASE_CALL_SECONDS = 3.0

# The end of a budget kept for closing the session (never more than half
# of it): the first half for a normal close, the second for a close whose
# connection had to be terminated.
CLEANUP_RESERVE_SECONDS = 0.8

# How long shutdown still gives closes left running after an overrun.
SHUTDOWN_CLOSE_WAIT_SECONDS = 0.5

# After an attempt that may have written the row unconfirmed, a process that
# does not lead writes nothing to it for this long. What it may have written
# expires LEASE_SECONDS after its statement ran, which is at most the
# statement timeout (2s, under LEASE_CALL_SECONDS) after the attempt ended;
# a healthy process then has a full interval to take the row.
HOLD_OFF_SECONDS = LEASE_SECONDS + LEASE_CALL_SECONDS + RENEW_INTERVAL_SECONDS

assert LEASE_CALL_SECONDS < RENEW_INTERVAL_SECONDS
# One failed renewal does not end leadership: the next attempt is sent, and
# has returned, before the deadline the last success set.
assert RENEW_INTERVAL_SECONDS + LEASE_CALL_SECONDS < LEASE_SECONDS - SAFETY_MARGIN_SECONDS

# worker_leases.holder is String(100).
HOLDER_MAX_LENGTH = 100

# Outcomes of an attempt.
HELD = "held"
NOT_HELD = "not_held"
UNKNOWN = "unknown"
BACKING_OFF = "backing_off"  # no statement sent: see "Back-off" above

# Outcomes of a release.
RELEASED = "released"  # the delete committed with this process's row
NOT_RELEASED = "not_released"  # the statement found no row of this process's
RELEASE_FAILED = "release_failed"  # not confirmed: the lease expires by itself


def make_holder_id(host: str | None = None) -> str:
    """A holder ID unique to this process: the Fly machine ID (the hostname
    when not on Fly) and a random suffix generated now, so two processes on
    one machine are distinct. Fits ``worker_leases.holder``."""
    if host is None:
        host = os.environ.get("FLY_MACHINE_ID") or ""
    if not host:
        try:
            host = socket.gethostname()
        except OSError:
            host = ""
    suffix = secrets.token_hex(8)
    host = (host or "unknown")[: HOLDER_MAX_LENGTH - len(suffix) - 1]
    return f"{host}-{suffix}"


def _refused_by_server(error: BaseException) -> bool:
    """Whether a statement failed with an error the database itself
    reported (a lock or statement timeout, a constraint...): the statement
    then did nothing. A lost connection, a timeout in the application or a
    cancellation say nothing about whether it ran."""
    if not isinstance(error, DBAPIError) or error.connection_invalidated:
        return False
    orig = error.orig
    return (
        getattr(orig, "sqlstate", None) is not None
        or getattr(orig, "sqlite_errorcode", None) is not None
    )


def _terminate(raw) -> bool:
    """Close a driver connection at once, without waiting for anything
    pending on it (asyncpg's ``terminate``), so a stalled clean-up on it
    fails instead of hanging and the server ends its transaction. Returns
    whether it could. Never raises."""
    terminate = getattr(getattr(raw, "driver_connection", None), "terminate", None)
    if not callable(terminate):
        return False
    try:
        terminate()
    except Exception as e:  # pragma: no cover - defensive
        logger.warning(f"Worker lease: terminating a connection failed: {e!r}")
        return False
    return True


class LeaderLease:
    """The ``workers`` lease, as seen by one process. See the module
    docstring.

    ``session_factory`` defaults to the application's
    ``async_session_factory``, looked up at each attempt. ``clock`` is the
    monotonic clock the local deadline is kept on (``time.monotonic``).
    """

    def __init__(
        self,
        session_factory: SessionFactory | None = None,
        *,
        holder: str | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._session_factory = session_factory
        self.holder = holder or make_holder_id()
        if len(self.holder) > HOLDER_MAX_LENGTH:
            raise ValueError(f"holder ID longer than {HOLDER_MAX_LENGTH} characters")
        self._clock = clock
        # Leader while clock() is below this. Moved only by an attempt that
        # confirmed the lease is held (forward, from that attempt's start)
        # or confirmed it is not (to minus infinity).
        self._deadline = float("-inf")
        # Incremented at each change from not leading to leading.
        self._epoch = 0
        self._admitting = True
        self._logged_leading = False
        self._last_attempt: float | None = None
        # The end of the last attempt that may have written the row without
        # confirming it; cleared by a confirmed answer.
        self._maybe_wrote_at: float | None = None
        self._backoff_logged_for: float | None = None
        # Attempts and the release, one at a time.
        self._lock = asyncio.Lock()
        self._task: asyncio.Task | None = None
        # Session closes left running after an overrun.
        self._closing: set[asyncio.Task] = set()

    @property
    def session_factory(self) -> SessionFactory:
        return self._session_factory or db_engine.async_session_factory

    @property
    def deadline(self) -> float:
        """The local deadline, on ``clock``; minus infinity when not held."""
        return self._deadline

    @property
    def epoch(self) -> int:
        """How many times this process has started leading."""
        return self._epoch

    def is_leader(self) -> bool:
        """Whether this process leads now: it is not shutting down and the
        local deadline has not passed. No I/O; never raises."""
        return self._admitting and self._clock() < self._deadline

    def begin_cycle(self) -> LeaderCheck | None:
        """None when this process does not lead now. Otherwise the check one
        worker cycle passes to its gates: True only while the process leads
        in the epoch the cycle began in. A lapse, however short, ends the
        cycle, even once leadership is regained."""
        if not self.is_leader():
            return None
        epoch = self._epoch

        def check() -> bool:
            return self._epoch == epoch and self.is_leader()

        return check

    # --- Acquire and renew ---

    def _now_held(self, began: float) -> None:
        """A confirmed "held". A new epoch begins if the process was not
        leading at this instant (never led, lost the lease, or its deadline
        passed before this answer)."""
        if not self._clock() < self._deadline:
            self._epoch += 1
        self._deadline = began + LEASE_SECONDS - SAFETY_MARGIN_SECONDS
        self._maybe_wrote_at = None

    def _now_not_held(self) -> None:
        self._deadline = float("-inf")
        self._maybe_wrote_at = None

    def _backing_off(self, now: float) -> bool:
        """Whether an attempt now must not write: the process does not lead
        and an earlier attempt may have written the row unconfirmed less
        than ``HOLD_OFF_SECONDS`` ago."""
        if self._maybe_wrote_at is None or now < self._deadline:
            return False
        resume = self._maybe_wrote_at + HOLD_OFF_SECONDS
        if now >= resume:
            return False
        if self._backoff_logged_for != self._maybe_wrote_at:
            self._backoff_logged_for = self._maybe_wrote_at
            logger.warning(
                f"Worker lease: {self.holder} writes nothing to the lease for "
                f"{resume - now:.0f}s: an earlier attempt may have extended it "
                f"unconfirmed, and it must expire so another process can take it"
            )
        return True

    async def attempt(self) -> str:
        """One acquire-or-renew attempt. Returns ``HELD``, ``NOT_HELD``,
        ``UNKNOWN`` or ``BACKING_OFF`` (no statement sent; see the module
        docstring) and moves the local deadline accordingly. Never raises an
        ``Exception``; returns within ``LEASE_CALL_SECONDS`` of taking its
        turn (attempts and the release run one at a time), clean-up
        included.

        Makes no attempt, and answers ``UNKNOWN``, once shutdown has begun:
        nothing may take the lease again after ``stop`` has started."""
        async with self._lock:
            if not self._admitting:
                return UNKNOWN
            began = self._clock()
            self._last_attempt = began
            if self._backing_off(began):
                self._note_change("no renewal succeeded before the local deadline")
                return BACKING_OFF
            outcome = UNKNOWN
            maybe_written = False

            async def work(db: AsyncSession) -> None:
                nonlocal outcome, maybe_written
                maybe_written = True  # from here the statement may run
                try:
                    held = await acquire_lease(db, LEASE_NAME, self.holder, LEASE_SECONDS)
                except Exception as e:
                    if _refused_by_server(e):
                        maybe_written = False
                    raise
                if held:
                    # A renewal counts only once committed: until then the
                    # row is unchanged for everyone else.
                    await db.commit()
                    outcome = HELD
                    self._now_held(began)
                else:
                    # The statement's answer, applied before the transaction
                    # is ended: nothing that happens while it is ended (a
                    # failure, a stall, a cancellation) can keep leadership.
                    outcome = NOT_HELD
                    self._now_not_held()
                    await db.rollback()

            try:
                await self._bounded(LEASE_CALL_SECONDS, work)
            except Exception as e:
                if outcome == UNKNOWN:
                    logger.warning(
                        f"Worker lease: attempt by {self.holder} failed ({e!r}); "
                        f"local deadline left unchanged"
                    )
                else:
                    logger.warning(
                        f"Worker lease: attempt by {self.holder} answered "
                        f"{outcome}, but ending its transaction failed ({e!r}); "
                        f"the answer stands"
                    )
            finally:
                # Also when cancelled: the statement may have run all the same.
                if outcome == UNKNOWN and maybe_written:
                    self._maybe_wrote_at = self._clock()

            if outcome == HELD:
                self._note_change("the renewal returned after its own deadline")
            elif outcome == NOT_HELD:
                self._note_change("another process holds the lease")
            else:
                self._note_change("no renewal succeeded before the local deadline")
            return outcome

    async def _bounded(
        self, budget: float, work: Callable[[AsyncSession], Awaitable[None]]
    ) -> None:
        """Run ``work(db)`` in a session and transaction of their own, within
        ``budget`` seconds in all, clean-up included.

        The statements (the timeouts first, then ``work``) run as a task of
        their own and must end ``CLEANUP_RESERVE_SECONDS`` (at most half the
        budget) before the budget runs out. If they have not, the driver
        connection is terminated first and the task cancelled after, and
        ``TimeoutError`` is raised. The order matters: a cancelled statement,
        commit or rollback makes SQLAlchemy invalidate the connection with a
        graceful close of its own (up to two seconds for asyncpg) that no
        timeout around it can cut; on a terminated connection that close
        returns at once. The same is done when the caller is cancelled.

        Closing the session then has what is left: a close still running
        near the end has its connection terminated, is awaited until the
        budget runs out, and is otherwise left to finish on its own
        (SQLAlchemy also shields a session's close from cancellation). An
        exception from ``work`` propagates once the close is done or
        abandoned."""
        loop = asyncio.get_running_loop()
        end = loop.time() + budget
        reserve = min(CLEANUP_RESERVE_SECONDS, budget / 2)
        db = self.session_factory()
        held: dict[str, object] = {}

        async def statements() -> None:
            connection = await db.connection()
            held["raw"] = await connection.get_raw_connection()
            await set_statement_timeout(db, LEASE_DB_TIMEOUT)
            await set_lock_timeout(db, LEASE_DB_TIMEOUT)
            await set_idle_in_transaction_timeout(db, LEASE_IDLE_TIMEOUT)
            await work(db)

        task = asyncio.create_task(statements())
        # Its outcome is read below, unless the caller is cancelled first.
        task.add_done_callback(lambda t: t.cancelled() or t.exception())
        overran = False
        try:
            done, _ = await asyncio.wait(
                {task}, timeout=max(0.0, end - reserve - loop.time())
            )
            overran = not done
        finally:
            # Reached on an overrun and also when the caller is cancelled.
            if not task.done():
                _terminate(held.get("raw"))
                task.cancel()
                await asyncio.wait(
                    {task}, timeout=max(0.0, end - reserve / 2 - loop.time())
                )
            if task.done():
                await self._close_within(db, held.get("raw"), end - reserve / 4, end)
            else:
                # Still running after its connection was cut: the session is
                # left to it, and closed once it ends.
                self._track(asyncio.create_task(self._close_after(task, db)))
                logger.warning(
                    f"Worker lease: a lease transaction of {self.holder} did not "
                    f"end after its connection was terminated; left to finish "
                    f"on its own"
                )
        if overran or task.cancelled():
            raise TimeoutError("lease statements ran out of their budget")
        error = task.exception()
        if error is not None:
            raise error

    @staticmethod
    async def _close_after(task: asyncio.Task, db: AsyncSession) -> None:
        await asyncio.gather(task, return_exceptions=True)
        await db.close()

    def _track(self, task: asyncio.Task) -> None:
        self._closing.add(task)
        task.add_done_callback(self._closed)

    async def _close_within(
        self, db: AsyncSession, raw, terminate_at: float, end: float
    ) -> None:
        """Close ``db``: wait until ``terminate_at`` (loop clock), then
        terminate its connection and wait until ``end``; see ``_bounded``.

        If the caller is cancelled while the close is still running (``stop``
        cancelling the renewer), the connection is terminated before the
        cancellation goes on, so a close stalled on a silent connection does
        not keep that connection checked out. ``_terminate`` reaches it only
        while this session still holds it: once returned to the pool its
        fairy no longer exposes a driver connection."""
        loop = asyncio.get_running_loop()
        closing = asyncio.create_task(db.close())
        self._track(closing)
        try:
            done, _ = await asyncio.wait(
                {closing}, timeout=max(0.0, terminate_at - loop.time())
            )
            if done:
                return
            terminated = _terminate(raw)
            logger.warning(
                f"Worker lease: closing a lease session of {self.holder} overran its "
                f"budget; "
                + ("its connection was terminated" if terminated else "its connection could not be terminated")
            )
            done, _ = await asyncio.wait({closing}, timeout=max(0.0, end - loop.time()))
            if not done:
                logger.warning(
                    f"Worker lease: a lease session of {self.holder} is still closing; "
                    f"left to finish on its own"
                )
        except asyncio.CancelledError:
            if not closing.done():
                _terminate(raw)
            raise

    def _closed(self, task: asyncio.Task) -> None:
        self._closing.discard(task)
        if not task.cancelled() and task.exception() is not None:
            logger.info(f"Worker lease: closing a lease session failed: {task.exception()!r}")

    def _note_change(self, why_lost: str) -> None:
        """Log leadership gained or lost, once per change, with the holder
        ID and the epoch. Only what the local state shows: leadership is
        checked locally, so a loss is logged when it is noticed (at the next
        attempt at the latest)."""
        leading = self.is_leader()
        if leading and not self._logged_leading:
            logger.info(
                f"Worker leadership gained by {self.holder} (epoch {self._epoch}); "
                f"valid locally for {self._deadline - self._clock():.1f}s unless renewed"
            )
        elif not leading and self._logged_leading:
            logger.warning(f"Worker leadership lost by {self.holder}: {why_lost}")
        self._logged_leading = leading

    async def start(self) -> None:
        """Make the first attempt now, so a lone instance leads from the
        start, then keep attempting every ``RENEW_INTERVAL_SECONDS`` in a
        background task. Bounded (``attempt``); never raises an
        ``Exception``."""
        await self.attempt()
        self._task = asyncio.create_task(self._renew_forever(), name="worker_lease")

    async def _renew_forever(self) -> None:
        while self._admitting:
            # Attempts are spaced from the start of the last one, so a slow
            # attempt does not stretch the interval.
            last = self._last_attempt if self._last_attempt is not None else self._clock()
            await asyncio.sleep(max(0.0, last + RENEW_INTERVAL_SECONDS - self._clock()))
            if not self._admitting:
                return
            self._note_change("no renewal succeeded before the local deadline")
            await self.attempt()

    # --- Shutdown ---

    def stop_admitting(self) -> None:
        """From now on ``is_leader()`` answers False, so does every cycle's
        check, and no attempt is made: no new worker cycle, and no Fly call
        from a worker, starts after this. Idempotent."""
        if self._admitting:
            self._admitting = False
            logger.info(f"Worker lease: {self.holder} stops admitting worker cycles")

    async def stop(self) -> str:
        """Stop admitting, cancel and join the renewal task, then release.
        Call it after the worker tasks have been cancelled and awaited.
        Returns the release's outcome; never raises an ``Exception``."""
        self.stop_admitting()
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        outcome = await self._release()
        if self._closing:
            await asyncio.wait(set(self._closing), timeout=SHUTDOWN_CLOSE_WAIT_SECONDS)
        return outcome

    async def _release(self) -> str:
        """Delete the lease row only if this process holds it, in its own
        bounded transaction (``_bounded``). Reached only through ``stop``,
        once the renewal task is joined; it also waits for any attempt in
        progress, and stops admitting first, so no attempt can write the
        row after it. Best effort: never raises an ``Exception``.

        Returns ``RELEASED`` only once the delete has committed,
        ``NOT_RELEASED`` when the statement found that this process no longer
        holds the lease (nothing deleted), and ``RELEASE_FAILED`` when it is
        not known: the lease then expires by itself within
        ``LEASE_SECONDS``."""
        self.stop_admitting()
        async with self._lock:
            self._deadline = float("-inf")
            outcome = RELEASE_FAILED

            async def work(db: AsyncSession) -> None:
                nonlocal outcome
                if await release_lease(db, LEASE_NAME, self.holder):
                    await db.commit()
                    outcome = RELEASED
                else:
                    outcome = NOT_RELEASED
                    await db.rollback()

            try:
                await self._bounded(RELEASE_CALL_SECONDS, work)
            except Exception as e:
                if outcome == RELEASE_FAILED:
                    logger.warning(
                        f"Worker lease: release by {self.holder} not confirmed ({e!r}); "
                        f"if it is still held it expires within {LEASE_SECONDS}s"
                    )
                else:
                    logger.warning(
                        f"Worker lease: release by {self.holder} answered {outcome}, "
                        f"but ending its transaction failed ({e!r}); the answer stands"
                    )
        if outcome == RELEASED:
            logger.info(f"Worker lease released by {self.holder}")
        elif outcome == NOT_RELEASED:
            logger.info(
                f"Worker lease not released by {self.holder}: it no longer holds it"
            )
        if self._logged_leading:
            logger.warning(f"Worker leadership lost by {self.holder}: shutting down")
            self._logged_leading = False
        return outcome
