"""Admin UI API routes (admin token auth)."""

import logging
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import verify_admin_token
from app.db import states
from app.db.engine import get_db
from app.db.models import BootTimeMetric, Machine, PoolEvent, Session
from app.db.operations import (
    count_machines_by_pool,
    finalize_destroyed,
    get_boot_metrics,
    get_machine,
    get_pool_config,
    get_session,
    list_machines,
    list_pool_events,
    list_sessions,
    transition_machine,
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

# States each admin machine action accepts. Everything a machine can be in
# except provisioning (not set up yet) and the destroy path, which an admin
# stop or start would otherwise pull a machine back out of.
ADMIN_STOP_FROM = frozenset(
    {states.COLD, states.STARTING, states.HOT, states.ASSIGNED, states.STOPPING}
)
ADMIN_START_FROM = ADMIN_STOP_FROM
# Destroy accepts every state not already on the destroy path.
ADMIN_DESTROY_FROM = states.NOT_DESTROYED - {states.DESTROY_QUEUE, states.DESTROYING}


def _not_in_state(machine_id: str, found: str | None, accepted) -> HTTPException:
    return HTTPException(
        status_code=409,
        detail=(
            f"Machine {machine_id} is {found}; this action needs one of "
            f"{', '.join(sorted(accepted))}"
        ),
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
    if machine.pool not in ADMIN_STOP_FROM:
        raise _not_in_state(machine_id, machine.pool, ADMIN_STOP_FROM)
    await _machine_svc.stop_machine(machine_id)
    result = await transition_machine(
        db, machine_id, states.COLD, ADMIN_STOP_FROM, reason="admin_stop"
    )
    if not result.applied:
        raise _not_in_state(machine_id, result.from_state, ADMIN_STOP_FROM)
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
    if machine.pool not in ADMIN_START_FROM:
        raise _not_in_state(machine_id, machine.pool, ADMIN_START_FROM)
    await _machine_svc.start_machine(machine_id)
    result = await transition_machine(
        db, machine_id, states.HOT, ADMIN_START_FROM, reason="admin_start"
    )
    if not result.applied:
        raise _not_in_state(machine_id, result.from_state, ADMIN_START_FROM)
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
    result = await transition_machine(
        db,
        machine_id,
        states.DESTROY_QUEUE,
        ADMIN_DESTROY_FROM,
        reason="admin_destroy",
    )
    if not result.applied:
        raise _not_in_state(machine_id, result.from_state, ADMIN_DESTROY_FROM)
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
    except Exception as e:
        logger.exception("Failed to create session")
        raise HTTPException(
            status_code=502,
            detail=f"Failed to create session: [{type(e).__name__}] {e}",
        )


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
    # Step 1: Pause immediately so replenisher stops creating machines
    await upsert_pool_config(db, paused=True)
    # Flush the pause flag so concurrent workers see it
    await db.flush()

    if not _machine_svc:
        return {"status": "paused", "destroyed": 0}

    # Step 2: Release all live sessions and queue all DB machines for destruction
    db_machines = await list_machines(db)
    for machine in db_machines:
        if machine.pool in ("destroyed", "destroying"):
            continue
        if machine.session_id:
            await update_session_status(
                db, machine.session_id, "released", "pool_stopped"
            )
            machine.session_id = None
        # Queue for destruction rather than marking destroyed immediately.
        # The destroy_processor handles the actual Fly API deletion.
        await transition_machine(
            db,
            machine.id,
            states.DESTROY_QUEUE,
            states.NOT_DESTROYED - {states.DESTROYING},
            reason="pool_stopped",
        )

    # Step 3: Also destroy any Fly machines that might not be in DB (orphans)
    destroyed = 0
    failed = 0
    try:
        fly_machines = await _machine_svc.list_machines()
    except Exception as e:
        logger.error(f"Failed to list Fly machines during pool stop: {e}")
        fly_machines = []

    for fm in fly_machines:
        mid = fm["id"]
        try:
            await _machine_svc.destroy_machine(mid)
            destroyed += 1
        except Exception as e:
            logger.warning(f"Failed to destroy {mid}: {e}")
            failed += 1

    # Step 4: Mark successfully destroyed machines as destroyed in DB
    # (the ones we just destroyed directly via Fly API)
    for machine in db_machines:
        if machine.pool == "destroy_queue":
            # Check if we already destroyed it in the Fly loop
            fly_ids_destroyed = {fm["id"] for fm in fly_machines} if fly_machines else set()
            if machine.id in fly_ids_destroyed or machine.id not in {
                fm["id"] for fm in fly_machines
            }:
                # Closes the running time and records the cost.
                await finalize_destroyed(
                    db, machine.id, {states.DESTROY_QUEUE}, reason="pool_stopped"
                )

    return {
        "status": "paused",
        "destroyed": destroyed,
        "failed": failed,
        "queued": sum(1 for m in db_machines if m.pool == "destroy_queue"),
    }


@router.post("/pool/start")
async def resume_pool(
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    await upsert_pool_config(db, paused=False)
    return {"status": "resumed"}
