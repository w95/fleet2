"""Admin UI API routes (admin token auth)."""

from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import verify_admin_token
from app.db.engine import get_db
from app.db.models import BootTimeMetric, Machine, PoolEvent, Session
from app.db.operations import (
    count_machines_by_pool,
    get_boot_metrics,
    get_machine,
    get_pool_config,
    get_session,
    list_machines,
    list_pool_events,
    list_sessions,
    update_machine_pool,
    update_session_status,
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
from app.services.machine_service import MachineService
from app.services.pool_manager import PoolManager

router = APIRouter(prefix="/api/ui", tags=["ui"])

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
        raise HTTPException(status_code=404, detail="Machine not found")
    return machine


@router.post("/machines/{machine_id}/stop")
async def force_stop_machine(
    machine_id: str,
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    if not _machine_svc:
        raise HTTPException(status_code=500, detail="Service not available")
    machine = await get_machine(db, machine_id)
    if not machine:
        raise HTTPException(status_code=404, detail="Machine not found")
    await _machine_svc.stop_machine(machine_id)
    await update_machine_pool(db, machine_id, "cold", "admin_stop")
    return {"status": "stopped"}


@router.post("/machines/{machine_id}/start")
async def force_start_machine(
    machine_id: str,
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    if not _machine_svc:
        raise HTTPException(status_code=500, detail="Service not available")
    machine = await get_machine(db, machine_id)
    if not machine:
        raise HTTPException(status_code=404, detail="Machine not found")
    await _machine_svc.start_machine(machine_id)
    await update_machine_pool(db, machine_id, "hot", "admin_start")
    return {"status": "started"}


@router.delete("/machines/{machine_id}")
async def destroy_machine(
    machine_id: str,
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    machine = await get_machine(db, machine_id)
    if not machine:
        raise HTTPException(status_code=404, detail="Machine not found")
    await update_machine_pool(db, machine_id, "destroy_queue", "admin_destroy")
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
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    if not _pool_manager:
        raise HTTPException(status_code=500, detail="Service not available")
    try:
        result = await _pool_manager.create_session(db, api_key="admin")
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))


@router.delete("/sessions/{session_id}")
async def admin_delete_session(
    session_id: str,
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    if not _pool_manager:
        raise HTTPException(status_code=500, detail="Service not available")
    session = await get_session(db, session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")
    await _pool_manager.release_session(db, session_id, reason="admin_release")
    return {"status": "released"}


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


@router.post("/pool/stop")
async def pause_pool(
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    await upsert_pool_config(db, paused=True)
    return {"status": "paused"}


@router.post("/pool/start")
async def resume_pool(
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    await upsert_pool_config(db, paused=False)
    return {"status": "resumed"}
