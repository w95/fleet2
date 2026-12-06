"""Admin UI API routes (admin token auth)."""

import logging
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

from fastapi import APIRouter, Depends, Request
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import verify_admin_token
from app.db import states
from app.db.engine import get_db
from app.db.models import BootTimeMetric, Machine, PoolEvent, Session
from app.db.operations import (
    count_machines_by_pool,
    end_live_sessions,
    get_boot_metrics,
    get_machine,
    get_pool_config,
    is_lock_timeout,
    list_machines,
    list_pool_events,
    list_sessions,
    record_pool_event,
    set_lock_timeout,
    transition_machine,
    upsert_pool_config,
)
from app.models.api import (
    BootMetricResponse,
    DashboardResponse,
    MachineResponse,
    PoolEventResponse,
    PoolStatusResponse,
    SessionResponse,
)
from app.errors import ApiError
from app.routers.sessions import (
    create_session_error,
    lock_timeout,
    release_response,
    session_not_found,
)
from app.services.machine_flows import COLD as STOPPED_COLD
from app.services.machine_flows import (
    STOPPED_TAKEN_OVER,
    STOPPING,
    TAKEN_OVER,
    UNCONFIRMED,
    PoolPaused,
)
from app.services.machine_service import MachineService
from app.services.pool_manager import (
    ADMIN_DESTROY_FROM,
    ADMIN_START_FROM,
    ADMIN_STOP_FROM,
    NOT_FOUND,
    LockBusy,
    MachineNotFound,
    PoolManager,
    StartFailed,
    WrongState,
)

router = APIRouter(prefix="/api/ui", tags=["ui"])

# States each admin machine action accepts (defined with the actions in
# app.services.pool_manager): stop takes hot and assigned, start takes cold,
# destroy takes every state not already on the destroy path. Anything else
# answers 409 before any Fly call.
ADMIN_ACCEPTS = {
    "stop": ADMIN_STOP_FROM,
    "start": ADMIN_START_FROM,
    "destroy": ADMIN_DESTROY_FROM,
}


def _not_in_state(machine_id: str, found: str | None, accepted) -> ApiError:
    return ApiError(
        409,
        "wrong_state",
        f"Machine {machine_id} is {found}; this action needs one of "
        f"{', '.join(sorted(accepted))}",
    )

_machine_svc: MachineService | None = None
_pool_manager: PoolManager | None = None


def set_services(machine_svc: MachineService, pool_mgr: PoolManager) -> None:
    global _machine_svc, _pool_manager
    _machine_svc = machine_svc
    _pool_manager = pool_mgr


# --- Dashboard ---


@router.get("/dashboard", response_model=DashboardResponse)
async def dashboard(
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    counts = await count_machines_by_pool(db)
    config = await get_pool_config(db)

    # Active sessions
    active = await list_sessions(db, status="live")

    # Today's sessions
    today_start = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0, tzinfo=None
    )
    today_stmt = select(func.count(Session.id)).where(
        Session.created_at >= today_start
    )
    today_result = await db.execute(today_stmt)
    total_today = today_result.scalar() or 0

    # Average boot time
    avg_stmt = select(func.avg(BootTimeMetric.total_ms)).where(
        BootTimeMetric.total_ms.isnot(None)
    )
    avg_result = await db.execute(avg_stmt)
    avg_boot = avg_result.scalar()

    return DashboardResponse(
        pool=PoolStatusResponse(
            total=sum(counts.values()),
            cold=counts.get("cold", 0),
            starting=counts.get("starting", 0),
            hot=counts.get("hot", 0),
            assigned=counts.get("assigned", 0),
            stopping=counts.get("stopping", 0),
            destroy_queue=counts.get("destroy_queue", 0),
            destroying=counts.get("destroying", 0),
            provisioning=counts.get("provisioning", 0),
            paused=config.paused if config else False,
        ),
        active_sessions=len(active),
        total_sessions_today=total_today,
        avg_boot_time_ms=avg_boot,
    )


# --- Machines ---


@router.get("/machines", response_model=list[MachineResponse])
async def get_machines(
    pool: str | None = None,
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    machines = await list_machines(db, pool=pool)
    return machines


@router.get("/machines/{machine_id}", response_model=MachineResponse)
async def get_machine_detail(
    machine_id: str,
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    machine = await get_machine(db, machine_id)
    if not machine:
        raise _machine_not_found()
    return machine


def _machine_not_found() -> ApiError:
    return ApiError(404, "machine_not_found", "Machine not found")


def _admin_errors(e: Exception) -> ApiError:
    """The HTTP answer for an admin machine action's refusal. Every message
    used is a fixed text written for the client; StartFailed's Fly error is
    its cause, logged by the handler, not sent."""
    if isinstance(e, MachineNotFound):
        return _machine_not_found()
    if isinstance(e, WrongState):
        return _not_in_state(e.machine_id, e.found, e.accepted)
    if isinstance(e, StartFailed):
        return ApiError(502, "machine_start_failed", str(e))
    if isinstance(e, LockBusy):
        return lock_timeout(e)
    # PoolPaused
    return ApiError(503, "pool_paused", str(e))


_ADMIN_REFUSALS = (MachineNotFound, WrongState, StartFailed, LockBusy, PoolPaused)

# What an admin stop reports: confirmed stopped (now cold), still stopping
# when the release limit was reached with the stop, retried until then,
# still failing or unconfirmed (the dead watcher finishes it), or taken over
# by another actor before a Fly call was sent.
_STOP_STATUS = {
    STOPPED_COLD: "stopped",
    STOPPING: "stopping",
    TAKEN_OVER: "taken_over",
    # Stopped on Fly, then moved by another actor before it was marked cold.
    STOPPED_TAKEN_OVER: "taken_over",
    # Stopped on Fly; whether the row was marked cold is not known.
    UNCONFIRMED: "unconfirmed",
}


def _require_pool_manager() -> PoolManager:
    if not _pool_manager:
        raise ApiError(500, "service_not_ready", "Service not available")
    return _pool_manager


@router.post("/machines/{machine_id}/stop")
async def force_stop_machine(
    machine_id: str,
    admin: str = Depends(verify_admin_token),
):
    """Stop a hot or assigned machine (409 otherwise, before any Fly call).
    An assigned machine's session is ended, as by a release; the stop is
    retried as a release's is. Returns once the machine is confirmed
    stopped and cold (``stopped``); when the 45-second limit is reached
    with the stop still failing or unconfirmed, Fly reports the machine
    gone, or a claim re-check could not be made (``stopping``); when Fly
    reported it stopped but marking it cold was cut off or failed
    (``unconfirmed``); or when another actor took the machine over, before
    a stop went out or after Fly reported it stopped (``taken_over``)."""
    pm = _require_pool_manager()
    try:
        outcome = await pm.admin_stop_machine(machine_id)
    except _ADMIN_REFUSALS as e:
        raise _admin_errors(e) from e
    return {"status": _STOP_STATUS[outcome]}


@router.post("/machines/{machine_id}/start")
async def force_start_machine(
    machine_id: str,
    admin: str = Depends(verify_admin_token),
):
    """Start a cold machine and make it hot (409 otherwise, before any Fly
    call; 503 while the pool is paused). A failed start answers 502 and
    leaves the machine starting for the dead watcher."""
    pm = _require_pool_manager()
    try:
        await pm.admin_start_machine(machine_id)
    except _ADMIN_REFUSALS as e:
        raise _admin_errors(e) from e
    return {"status": "started"}


@router.delete("/machines/{machine_id}")
async def destroy_machine(
    machine_id: str,
    admin: str = Depends(verify_admin_token),
):
    """Queue a machine for the destroy processor; an assigned machine's
    session is ended in the same transaction. No Fly call."""
    pm = _require_pool_manager()
    try:
        await pm.admin_destroy_machine(machine_id)
    except _ADMIN_REFUSALS as e:
        raise _admin_errors(e) from e
    return {"status": "queued_for_destroy"}


# --- Sessions ---


@router.get("/sessions", response_model=list[SessionResponse])
async def get_sessions(
    status: str | None = None,
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    sessions = await list_sessions(db, status=status)
    return sessions


@router.post("/sessions/create", response_model=dict)
async def admin_create_session(
    request: Request,
    admin: str = Depends(verify_admin_token),
):
    pm = _require_pool_manager()
    try:
        return await pm.create_session(
            api_key="admin", is_disconnected=request.is_disconnected
        )
    except Exception as e:
        raise create_session_error(e) from e


@router.delete("/sessions/{session_id}")
async def admin_delete_session(
    session_id: str,
    admin: str = Depends(verify_admin_token),
):
    """Release a session synchronously, like ``DELETE /sessions/{id}``."""
    pm = _require_pool_manager()
    try:
        result = await pm.release_session(session_id, reason="admin_release")
    except LockBusy as e:
        raise lock_timeout(e) from e
    if result.outcome == NOT_FOUND:
        raise session_not_found()
    return release_response(result)


# --- Metrics ---


@router.get("/metrics", response_model=list[BootMetricResponse])
async def get_metrics(
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    metrics = await get_boot_metrics(db)
    return metrics


# --- Events ---


@router.get("/events", response_model=list[PoolEventResponse])
async def get_events(
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    events = await list_pool_events(db)
    return events


# --- Pool control ---


# Pool stop queues every machine not already on the destroy path. Rows in
# destroy_queue keep their place; rows in destroying are the processor's.
POOL_STOP_QUEUES = states.NOT_DESTROYED - states.DESTROY_PATH


@router.post("/pool/stop")
async def pause_pool(
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    """Pause the pool, end every live session and queue every machine for
    the destroy processor, in one transaction committed before the response.
    Makes no Fly calls.

    Lock order: the pool_config row (exclusively, so allocations that take
    it shared wait), then every live session, then the machines one by one.
    Every session is ended before any machine is locked.

    Every lock wait is bounded. If one runs out, the whole transaction is
    rolled back and the answer is 503: nothing is half-applied, and the
    operator can retry.
    """
    try:
        return await _stop_pool(db)
    except Exception as e:
        if not is_lock_timeout(e):
            raise
        await db.rollback()
        logger.warning(f"Pool stop gave up waiting for a lock: {e}")
        raise ApiError(
            503,
            "lock_timeout",
            "Pool stop timed out waiting for a lock; nothing was changed. Retry.",
        ) from e


async def _stop_pool(db: AsyncSession) -> dict:
    await set_lock_timeout(db)
    await upsert_pool_config(db, paused=True)

    ended = await end_live_sessions(db, "released", "pool_stopped")

    machine_ids = list(
        await db.scalars(
            select(Machine.id)
            .where(Machine.pool.in_(sorted(POOL_STOP_QUEUES)))
            .order_by(Machine.id)
        )
    )
    queued = 0
    for machine_id in machine_ids:
        # No generation: whatever state it reached since the read above, if
        # it is still one pool stop queues, it is queued. Bumping the
        # generation makes any in-flight work on it fail its guard.
        result = await transition_machine(
            db,
            machine_id,
            states.DESTROY_QUEUE,
            POOL_STOP_QUEUES,
            reason="pool_stopped",
            session_id=None,
        )
        if result.applied:
            queued += 1
        else:
            logger.info(
                f"Pool stop: machine {machine_id} is now {result.from_state}; "
                f"not queued"
            )

    await record_pool_event(
        db,
        event_type="pool_stopped",
        details=f"sessions_ended={len(ended)} machines_queued={queued}",
    )
    # Before the response: get_db would commit only after it is sent.
    await db.commit()
    return {
        "status": "paused",
        "sessions_ended": len(ended),
        "machines_queued": queued,
    }


@router.post("/pool/start")
async def resume_pool(
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    """Resume the pool, committed before the response. Takes the
    ``pool_config`` row exclusively, like pool stop, so it waits for
    allocations holding it shared; the wait is bounded, and if it runs out
    the transaction is rolled back and the answer is 503 with nothing
    changed."""
    try:
        await set_lock_timeout(db)
        await upsert_pool_config(db, paused=False)
        await db.commit()
    except Exception as e:
        if not is_lock_timeout(e):
            raise
        await db.rollback()
        logger.warning(f"Pool resume gave up waiting for a lock: {e}")
        raise ApiError(
            503,
            "lock_timeout",
            "Pool resume timed out waiting for a lock; nothing was changed. Retry.",
        ) from e
    return {"status": "resumed"}
