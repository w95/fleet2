"""Readiness: ``GET /ready`` (no auth required).

``/health`` says the process is up. It never touches the database, and Fly
routes on it (fly.toml), so a database outage does not take every instance
out of routing at once. ``/ready`` says whether this instance can use the
database now, for a deploy script, a monitor or an operator:

* 200 ``{"status": "ready"}`` when ``SELECT 1`` answered in time;
* 503 ``{"status": "not_ready", "reason": "database"}`` when it failed or ran
  out of time. What went wrong is logged, never returned.

The query is bounded twice: in the database, by the statement, lock and
idle-in-transaction timeouts of ``app.db.operations`` (``READY_DB_TIMEOUT``),
and in the application, by ``READY_DEADLINE_SECONDS`` around everything,
checking a connection out and connecting included. At the deadline the probe
answers 503 at once; the query is cancelled and left to unwind in the
background, so a database that does not answer at all cannot hold a probe.

With the admin token (``Authorization: Bearer <ADMIN_TOKEN>``, as the admin
routes) the body adds what explains whether workers run here:

* ``lease``: the ``workers`` lease row as committed (``holder``,
  ``expires_at`` by the database clock, in UTC, and
  ``holder_is_this_instance``), read
  within what is left of the same deadline; ``holder`` null when there is no
  row, ``lease`` null when it could not be read;
* ``leading``: whether this instance leads now (``LeaderLease.is_leader``:
  local state, which can disagree with the row, e.g. after a lapse);
* ``seconds_since_last_cycle``: for each worker loop, the seconds since its
  last completed cycle in this process, null if none has completed here
  (``app.workers.cycles``).

Without the token, or with a wrong one, the body is the basic one and the
status the same: never a 401, since this is a probe.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import timezone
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

# In the application: the whole check, lease read included, answers within
# this, whatever the database or the network does.
READY_DEADLINE_SECONDS = 2.0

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
    """``work(db)`` in a session and transaction of its own (rolled back,
    it only reads), under ``READY_DB_TIMEOUT`` in the database and
    ``seconds`` in all. Returns what ``work`` returned, raises what it
    raised, or ``TimeoutError`` at the deadline. The session factory is the
    application's ``async_session_factory``, looked up at each call."""

    async def run() -> T:
        async with db_engine.async_session_factory() as db:
            await set_statement_timeout(db, READY_DB_TIMEOUT)
            await set_lock_timeout(db, READY_DB_TIMEOUT)
            await set_idle_in_transaction_timeout(db, READY_IDLE_TIMEOUT)
            return await work(db)

    task = asyncio.create_task(run(), name="ready_check")
    try:
        done, _ = await asyncio.wait({task}, timeout=max(0.0, seconds))
    finally:
        # The deadline passed, or the request itself was cancelled.
        if not task.done():
            _abandon(task)
    if not done:
        raise TimeoutError(f"no answer within {seconds:.2f}s")
    return task.result()


async def _select_one(db: AsyncSession) -> None:
    await db.execute(text(READY_QUERY))


async def _lease_row(db: AsyncSession):
    return await read_lease(db, LEASE_NAME)


async def _read_lease(request: Request, seconds: float) -> ReadyLease | None:
    """The lease row within ``seconds``, or None if it could not be read."""
    if seconds <= 0:
        return None
    try:
        row = await bounded_read(_lease_row, seconds)
    except Exception as e:
        logger.warning(f"Readiness check: could not read the worker lease ({e!r})")
        return None
    lease = getattr(request.app.state, "worker_lease", None)
    holder, expires_at = row if row is not None else (None, None)
    if expires_at is not None and expires_at.tzinfo is None:
        # Stored naive, in UTC (operations.utc_now): say so in the answer.
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    return ReadyLease(
        holder=holder,
        expires_at=expires_at,
        holder_is_this_instance=lease is not None and holder == lease.holder,
    )


def _process_details(request: Request) -> dict:
    """What this process knows without the database."""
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
    loop = asyncio.get_running_loop()
    end = loop.time() + READY_DEADLINE_SECONDS
    admin = is_admin(credentials)

    try:
        await bounded_read(_select_one, READY_DEADLINE_SECONDS)
    except Exception as e:
        logger.warning(f"Readiness check failed: database ({e!r})")
        body = ReadyResponse(
            status="not_ready",
            reason="database",
            **({"lease": None, **_process_details(request)} if admin else {}),
        )
        return JSONResponse(
            status_code=503, content=body.model_dump(mode="json", exclude_unset=True)
        )

    if not admin:
        return ReadyResponse(status="ready")
    return ReadyResponse(
        status="ready",
        lease=await _read_lease(request, end - loop.time()),
        **_process_details(request),
    )
