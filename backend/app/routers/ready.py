"""Readiness: ``GET /ready`` (no auth required).

``/health`` says the process is up. It never touches the database, and Fly
routes on it (fly.toml), so a database outage does not take every instance
out of routing at once. ``/ready`` says whether this instance can use the
database now, for a deploy script, a monitor or an operator:

* 200 ``{"status": "ready"}`` when ``SELECT 1`` answered in time;
* 503 when it failed or ran out of time, in the error format every error
  response has (``app.errors``) plus the probe's own fields:
  ``{"status": "not_ready", "reason": "database", "detail": ...,
  "code": "not_ready", "request_id": ...}``. What went wrong is logged,
  never returned.

The query is bounded twice: in the database, by the statement, lock and
idle-in-transaction timeouts of ``app.db.operations`` (``READY_DB_TIMEOUT``),
and in the application, by ``READY_DEADLINE_SECONDS`` around everything,
checking a connection out and connecting included. At the deadline the
check gives up at once; the query is cancelled and left to unwind in the
background, so a database that does not answer at all cannot hold a probe.

**One check at a time, reused for a second.** This is the only route that
uses the database without credentials, so a flood of probes must not be
able to fill the connection pool the API needs. At most one check runs at
a time: a caller that arrives while one is in flight awaits it, and its
result is answered to every caller for ``READY_CACHE_SECONDS`` after it
finished. Whatever the request rate, an instance runs at most about one
check per second, on one connection at a time. A caller that goes away
does not cancel the check the others are waiting on.

A check is ``SELECT 1``, then, within what is left of the same deadline,
the ``workers`` lease row, so the admin's details come from the same
single flight and never add a query of their own. Only ``SELECT 1``
decides the status.

With the admin token (``Authorization: Bearer <ADMIN_TOKEN>``, as the admin
routes) the body adds what explains whether workers run here:

* ``lease``: the ``workers`` lease row as the check read it (``holder``,
  ``expires_at`` by the database clock, in UTC, and
  ``holder_is_this_instance``), so up to ``READY_CACHE_SECONDS`` old;
  ``holder`` null when there is no row, ``lease`` null when it could not be
  read;
* ``leading``: whether this instance leads now (``LeaderLease.is_leader``:
  local state, read at each request, which can disagree with the row, e.g.
  after a lapse);
* ``seconds_since_last_cycle``: for each worker loop, the seconds since its
  last completed cycle in this process, null if none has completed here
  (``app.workers.cycles``), read at each request.

Without the token, or with a wrong one, the body is the basic one and the
status the same: never a 401, since this is a probe.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TypeVar

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import bearer_scheme, is_admin
from app.db import engine as db_engine
from app.db.operations import (
    read_lease,
    set_idle_in_transaction_timeout,
    set_lock_timeout,
    set_statement_timeout,
)
from app.errors import error_body
from app.models.api import ReadyLease, ReadyResponse
from app.workers.cycles import worker_cycles
from app.workers.leader import LEASE_NAME

logger = logging.getLogger(__name__)

router = APIRouter(tags=["health"])

READY_QUERY = "SELECT 1"

# In the database: the server cancels a statement, or a lock wait, that runs
# longer, well within the deadline; and ends the transaction if the client
# leaves it idle (gone between two statements).
READY_DB_TIMEOUT = "1s"
READY_IDLE_TIMEOUT = "5s"

# In the application: a whole check, lease read included, ends within this,
# whatever the database or the network does.
READY_DEADLINE_SECONDS = 2.0

# How long a finished check's result is answered without a new one.
READY_CACHE_SECONDS = 1.0

# The 503's error-format fields (app.errors).
NOT_READY_CODE = "not_ready"
NOT_READY_DETAIL = "The database is not ready"

T = TypeVar("T")

# Checks cancelled at the deadline, referenced until they have unwound.
_abandoned: set[asyncio.Task] = set()


def _abandon(task: asyncio.Task) -> None:
    """Cancel ``task`` and let it unwind on its own: its session's close
    (which may wait on the dead connection a while) is not waited for."""
    task.cancel()
    _abandoned.add(task)

    def unwound(t: asyncio.Task) -> None:
        _abandoned.discard(t)
        if not t.cancelled():
            t.exception()  # retrieved, so it is not reported as unhandled

    task.add_done_callback(unwound)


async def bounded_read(work: Callable[[AsyncSession], Awaitable[T]], seconds: float) -> T:
    """``work(db)`` in a session and transaction of its own (it only reads;
    closing the session rolls it back), under ``READY_DB_TIMEOUT`` in the
    database and ``seconds`` in all. Returns what ``work`` returned, raises
    what it raised, or ``TimeoutError`` at the deadline. The session factory
    is the application's ``async_session_factory``, looked up at each call."""

    async def run() -> T:
        async with db_engine.async_session_factory() as db:
            await set_statement_timeout(db, READY_DB_TIMEOUT)
            await set_lock_timeout(db, READY_DB_TIMEOUT)
            await set_idle_in_transaction_timeout(db, READY_IDLE_TIMEOUT)
            return await work(db)

    task = asyncio.create_task(run(), name="ready_query")
    try:
        done, _ = await asyncio.wait({task}, timeout=max(0.0, seconds))
    finally:
        # The deadline passed, or the caller itself was cancelled.
        if not task.done():
            _abandon(task)
    if not done:
        raise TimeoutError(f"no answer within {seconds:.2f}s")
    return task.result()


async def _select_one(db: AsyncSession) -> None:
    await db.execute(text(READY_QUERY))


async def _lease_row(db: AsyncSession):
    return await read_lease(db, LEASE_NAME)


@dataclass(frozen=True)
class CheckResult:
    """One database check, shared by every caller it answers."""

    ready: bool
    # The lease row (holder, expires_at), or None when there is none; only
    # meaningful when lease_read.
    lease_row: tuple[str, datetime] | None
    lease_read: bool
    # When it finished, on the event loop's clock.
    finished_at: float


async def _check() -> CheckResult:
    """``SELECT 1``, then the lease row in what is left of the deadline.
    Never raises an ``Exception``: a failure is logged, once per check."""
    loop = asyncio.get_running_loop()
    end = loop.time() + READY_DEADLINE_SECONDS
    try:
        await bounded_read(_select_one, READY_DEADLINE_SECONDS)
    except Exception as e:
        logger.warning(f"Readiness check failed: database ({e!r})")
        return CheckResult(False, None, False, loop.time())
    row, read = None, False
    left = end - loop.time()
    if left > 0:
        try:
            row, read = await bounded_read(_lease_row, left), True
        except Exception as e:
            logger.warning(f"Readiness check: could not read the worker lease ({e!r})")
    return CheckResult(True, row, read, loop.time())


class _SingleFlight:
    """The check in flight, if any, and the last finished one, for one event
    loop (a new loop, as between test runs, starts afresh)."""

    def __init__(self) -> None:
        self.loop: asyncio.AbstractEventLoop | None = None
        self.task: asyncio.Task | None = None
        self.last: CheckResult | None = None

    def reset(self) -> None:
        self.loop, self.task, self.last = None, None, None

    async def result(self) -> CheckResult:
        loop = asyncio.get_running_loop()
        if self.loop is not loop:
            self.reset()
            self.loop = loop
        last = self.last
        if last is not None and loop.time() - last.finished_at < READY_CACHE_SECONDS:
            return last
        if self.task is None:
            task = loop.create_task(_check(), name="ready_check")
            self.task = task

            def finished(t: asyncio.Task) -> None:
                if self.task is t:
                    self.task = None
                    if not t.cancelled() and t.exception() is None:
                        self.last = t.result()

            task.add_done_callback(finished)
        # Shielded: a caller that goes away does not cancel the check the
        # others are waiting on.
        return await asyncio.shield(self.task)


_flight = _SingleFlight()


def reset() -> None:
    """Forget the check in flight and the cached result (tests)."""
    _flight.reset()


def _lease_view(request: Request, result: CheckResult) -> ReadyLease | None:
    if not result.lease_read:
        return None
    lease = getattr(request.app.state, "worker_lease", None)
    holder, expires_at = result.lease_row if result.lease_row is not None else (None, None)
    if expires_at is not None and expires_at.tzinfo is None:
        # Stored naive, in UTC (operations.utc_now): say so in the answer.
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    return ReadyLease(
        holder=holder,
        expires_at=expires_at,
        holder_is_this_instance=lease is not None and holder == lease.holder,
    )


def _process_details(request: Request) -> dict:
    """What this process knows without the database, read now."""
    lease = getattr(request.app.state, "worker_lease", None)
    return {
        "leading": lease is not None and lease.is_leader(),
        "seconds_since_last_cycle": {
            worker: None if seconds is None else round(seconds, 3)
            for worker, seconds in worker_cycles.seconds_since_last().items()
        },
    }


@router.get(
    "/ready",
    response_model=ReadyResponse,
    response_model_exclude_unset=True,
    responses={503: {"model": ReadyResponse, "description": "The database check failed"}},
)
async def ready(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
):
    """Readiness: whether this instance can use the database now."""
    result = await _flight.result()
    details = (
        {"lease": _lease_view(request, result), **_process_details(request)}
        if is_admin(credentials)
        else {}
    )

    if not result.ready:
        body = ReadyResponse(
            status="not_ready",
            reason="database",
            **error_body(NOT_READY_DETAIL, NOT_READY_CODE),
            **details,
        )
        return JSONResponse(
            status_code=503, content=body.model_dump(mode="json", exclude_unset=True)
        )
    return ReadyResponse(status="ready", **details)
