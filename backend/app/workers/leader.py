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
  falls at least the margin before anyone else can take the row.
* **Three outcomes per attempt.** Held (statement and commit succeeded): the
  deadline moves. Not held (the statement returned no row: another process
  holds an unexpired lease): leadership ends at once, whatever happens while
  the transaction is ended. Unknown (an error, a timeout, a lock wait that
  ran out, or a commit that did not confirm): the deadline is left exactly
  as it was, so the process leads until it passes and then stops, unless a
  later attempt succeeds first.
* **Bounded.** Each attempt runs in its own short transaction with a
  statement and lock timeout (``LEASE_DB_TIMEOUT``) and an application
  deadline around it (``LEASE_CALL_SECONDS``). The lease row is never read
  or written in a transaction that touches ``pool_config``, a session or a
  machine.
* **Renewal** is attempted every ``RENEW_INTERVAL_SECONDS``, by leaders and
  non-leaders alike, so a non-leader takes over after a clean release or
  after expiry.
* **Shutdown** (``stop``): ``is_leader`` answers False from the first step,
  the renewal task is stopped, then the row is deleted only if this process
  still holds it, so a process that has lost the lease cannot release
  another's. Best effort and bounded; if it fails, the lease expires within
  ``LEASE_SECONDS``.

``is_leader()`` reads only the local deadline: no I/O, cannot fail. Workers
call it at the top of every cycle and pass it to every helper that makes a
Fly call (``phases.require_leader``), which asks it immediately before each
call.
"""

import asyncio
import logging
import os
import secrets
import socket
import time
from collections.abc import Callable

from app.db import engine as db_engine
from app.db.operations import (
    acquire_lease,
    release_lease,
    set_lock_timeout,
    set_statement_timeout,
)
from app.workers.phases import SessionFactory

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

# Bounds on one lease statement: in the database (statement and lock waits)
# and, around the whole attempt, in the application.
LEASE_DB_TIMEOUT = "2s"
LEASE_CALL_SECONDS = 3.0

# The same bounds for the release at shutdown.
RELEASE_CALL_SECONDS = 3.0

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
        self._admitting = True
        self._logged_leading = False
        self._last_attempt: float | None = None
        self._task: asyncio.Task | None = None

    @property
    def session_factory(self) -> SessionFactory:
        return self._session_factory or db_engine.async_session_factory

    @property
    def deadline(self) -> float:
        """The local deadline, on ``clock``; minus infinity when not held."""
        return self._deadline

    def is_leader(self) -> bool:
        """Whether this process may run worker steps now: it is not shutting
        down and the local deadline has not passed. No I/O; never raises."""
        return self._admitting and self._clock() < self._deadline

    # --- Acquire and renew ---

    async def attempt(self) -> str:
        """One acquire-or-renew attempt. Returns ``HELD``, ``NOT_HELD`` or
        ``UNKNOWN`` (see the module docstring) and moves the local deadline
        accordingly. Never raises an ``Exception``.

        Makes no attempt, and answers ``UNKNOWN``, once shutdown has begun:
        nothing may take the lease again after ``stop`` has started."""
        if not self._admitting:
            return UNKNOWN
        began = self._clock()
        self._last_attempt = began
        outcome = UNKNOWN
        try:
            async with asyncio.timeout(LEASE_CALL_SECONDS):
                async with self.session_factory() as db:
                    await set_statement_timeout(db, LEASE_DB_TIMEOUT)
                    await set_lock_timeout(db, LEASE_DB_TIMEOUT)
                    held = await acquire_lease(db, LEASE_NAME, self.holder, LEASE_SECONDS)
                    if held:
                        # A renewal counts only once committed: until then
                        # the row is unchanged for everyone else.
                        await db.commit()
                        outcome = HELD
                    else:
                        # The statement's answer. Ending the transaction can
                        # still fail, and that must not turn "another
                        # process holds it" into "unknown".
                        outcome = NOT_HELD
                        await db.rollback()
        except Exception as e:
            if outcome == UNKNOWN:
                logger.warning(
                    f"Worker lease: attempt by {self.holder} failed ({e!r}); "
                    f"local deadline left unchanged"
                )
            else:
                logger.warning(
                    f"Worker lease: attempt by {self.holder} answered {outcome}, "
                    f"but ending its transaction failed ({e!r}); the answer stands"
                )

        if outcome == HELD:
            self._deadline = began + LEASE_SECONDS - SAFETY_MARGIN_SECONDS
            self._note_change("the renewal returned after its own deadline")
        elif outcome == NOT_HELD:
            self._deadline = float("-inf")
            self._note_change("another process holds the lease")
        else:
            self._note_change("no renewal succeeded before the local deadline")
        return outcome

    def _note_change(self, why_lost: str) -> None:
        """Log leadership gained or lost, once per change, with the holder
        ID. Only what the local state shows: leadership is checked locally,
        so a loss is logged when it is noticed (at the next attempt at the
        latest)."""
        leading = self.is_leader()
        if leading and not self._logged_leading:
            logger.info(
                f"Worker leadership gained by {self.holder}; valid locally for "
                f"{self._deadline - self._clock():.1f}s unless renewed"
            )
        elif not leading and self._logged_leading:
            logger.warning(f"Worker leadership lost by {self.holder}: {why_lost}")
        self._logged_leading = leading

    async def start(self) -> None:
        """Make the first attempt now, so a lone instance leads from the
        start, then keep attempting every ``RENEW_INTERVAL_SECONDS`` in a
        background task. Bounded by ``LEASE_CALL_SECONDS``; never raises an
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
        """From now on ``is_leader()`` answers False and no attempt is made:
        no new worker cycle, and no Fly call from a worker, starts after
        this. Idempotent."""
        if self._admitting:
            self._admitting = False
            logger.info(f"Worker lease: {self.holder} stops admitting worker cycles")

    async def stop(self) -> str:
        """Stop admitting, stop the renewal task, then release. Call it after
        the worker tasks have been cancelled and awaited. Returns the
        release's outcome; never raises an ``Exception``."""
        self.stop_admitting()
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        return await self.release()

    async def release(self) -> str:
        """Delete the lease row only if this process holds it, in its own
        bounded transaction. Best effort: never raises an ``Exception``.

        Returns ``RELEASED`` only once the delete has committed,
        ``NOT_RELEASED`` when the statement found that this process no longer
        holds the lease (nothing deleted), and ``RELEASE_FAILED`` when it is
        not known: the lease then expires by itself within
        ``LEASE_SECONDS``. Stops admitting first, so nothing renews after
        it."""
        self.stop_admitting()
        self._deadline = float("-inf")
        outcome = RELEASE_FAILED
        try:
            async with asyncio.timeout(RELEASE_CALL_SECONDS):
                async with self.session_factory() as db:
                    await set_statement_timeout(db, LEASE_DB_TIMEOUT)
                    await set_lock_timeout(db, LEASE_DB_TIMEOUT)
                    if await release_lease(db, LEASE_NAME, self.holder):
                        await db.commit()
                        outcome = RELEASED
                    else:
                        outcome = NOT_RELEASED
                        await db.rollback()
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
