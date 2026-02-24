"""Database operations for machines and sessions."""

from datetime import datetime, timezone

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    BootTimeMetric,
    Machine,
    MachineStateTransition,
    PoolConfig,
    PoolEvent,
    Session,
    SessionExtension,
)


# --- Machine operations ---


async def claim_hot_machine(db: AsyncSession) -> Machine | None:
    """Atomically claim a hot machine using FOR UPDATE SKIP LOCKED.

    Falls back to plain SELECT for SQLite (test environments).
    """
    stmt = select(Machine).where(Machine.pool == "hot").limit(1)
    try:
        result = await db.execute(stmt.with_for_update(skip_locked=True))
    except Exception:
        result = await db.execute(stmt)
    machine = result.scalar_one_or_none()
    if machine:
        machine.pool = "assigned"
    return machine


async def claim_cold_machine(db: AsyncSession) -> Machine | None:
    """Atomically claim a cold machine to start it.

    Falls back to plain SELECT for SQLite (test environments).
    """
    stmt = select(Machine).where(Machine.pool == "cold").limit(1)
    try:
        result = await db.execute(stmt.with_for_update(skip_locked=True))
    except Exception:
        result = await db.execute(stmt)
    machine = result.scalar_one_or_none()
    if machine:
        machine.pool = "starting"
    return machine


async def get_machine(db: AsyncSession, machine_id: str) -> Machine | None:
    result = await db.execute(select(Machine).where(Machine.id == machine_id))
    return result.scalar_one_or_none()


async def list_machines(
    db: AsyncSession,
    pool: str | None = None,
    include_destroying: bool = False,
) -> list[Machine]:
    if pool:
        stmt = select(Machine).where(Machine.pool == pool)
    else:
        excluded = ["destroyed"]
        if not include_destroying:
            excluded.append("destroying")
        stmt = select(Machine).where(Machine.pool.notin_(excluded))
    stmt = stmt.order_by(Machine.created_at.desc())
    result = await db.execute(stmt)
    return list(result.scalars().all())


async def create_machine_record(
    db: AsyncSession,
    machine_id: str,
    fly_app: str,
    region: str,
    size: str,
    image: str,
    ip: str | None = None,
    pool: str = "cold",
) -> Machine:
    machine = Machine(
        id=machine_id,
        fly_app=fly_app,
        region=region,
        size=size,
        image=image,
        ip=ip,
        pool=pool,
    )
    db.add(machine)
    await db.flush()
    return machine


async def update_machine_pool(
    db: AsyncSession, machine_id: str, new_pool: str, reason: str | None = None
) -> Machine | None:
    machine = await get_machine(db, machine_id)
    if machine:
        old_pool = machine.pool
        now = datetime.utcnow()

        # Track hot-time: accumulate seconds when leaving a running state
        running_states = ("hot", "assigned")
        if old_pool in running_states and new_pool not in running_states:
            if machine.hot_since:
                elapsed = int((now - machine.hot_since).total_seconds())
                machine.total_hot_seconds = (machine.total_hot_seconds or 0) + elapsed
                machine.hot_since = None
        # Start tracking when entering a running state
        elif new_pool in running_states and old_pool not in running_states:
            machine.hot_since = now

        machine.pool = new_pool
        if new_pool == "destroyed":
            machine.destroyed_at = now
            # Final hot-time accumulation if destroyed while running
            if machine.hot_since:
                elapsed = int((now - machine.hot_since).total_seconds())
                machine.total_hot_seconds = (machine.total_hot_seconds or 0) + elapsed
                machine.hot_since = None

        await record_state_transition(db, machine_id, old_pool, new_pool, reason)
        await db.flush()
    return machine


async def pop_destroy_queue(db: AsyncSession) -> Machine | None:
    """Claim one machine from destroy queue atomically.

    Sets pool to 'destroying' (in-flight) so the caller can mark it
    'destroyed' only after the Fly API confirms deletion.  If the API
    call fails, dead_watcher will re-queue the machine.
    """
    stmt = select(Machine).where(
        Machine.pool.in_(["destroy_queue", "destroying"])
    ).limit(1)
    try:
        result = await db.execute(stmt.with_for_update(skip_locked=True))
    except Exception:
        result = await db.execute(stmt)
    machine = result.scalar_one_or_none()
    if machine:
        machine.pool = "destroying"
    return machine


async def count_machines_by_pool(db: AsyncSession) -> dict[str, int]:
    stmt = (
        select(Machine.pool, func.count(Machine.id))
        .where(Machine.pool.notin_(["destroyed", "destroying"]))
        .group_by(Machine.pool)
    )
    result = await db.execute(stmt)
    return dict(result.all())


# --- Session operations ---


async def create_session_record(
    db: AsyncSession,
    session_id: str,
    machine_id: str | None = None,
    api_key: str | None = None,
    ttl: int = 600,
) -> Session:
    session = Session(
        id=session_id,
        machine_id=machine_id,
        api_key=api_key,
        ttl=ttl,
        status="pending",
    )
    db.add(session)
    await db.flush()
    return session


async def get_session(db: AsyncSession, session_id: str) -> Session | None:
    result = await db.execute(select(Session).where(Session.id == session_id))
    return result.scalar_one_or_none()


async def list_sessions(
    db: AsyncSession, status: str | None = None, limit: int = 100
) -> list[Session]:
    stmt = select(Session)
    if status:
        stmt = stmt.where(Session.status == status)
    stmt = stmt.order_by(Session.created_at.desc()).limit(limit)
    result = await db.execute(stmt)
    return list(result.scalars().all())


async def get_expired_sessions(db: AsyncSession) -> list[Session]:
    now = datetime.utcnow()
    stmt = select(Session).where(
        Session.status == "live",
        Session.expires_at <= now,
    )
    result = await db.execute(stmt)
    return list(result.scalars().all())


async def update_session_status(
    db: AsyncSession,
    session_id: str,
    status: str,
    release_reason: str | None = None,
) -> Session | None:
    session = await get_session(db, session_id)
    if session:
        session.status = status
        if status == "released" or status == "expired" or status == "lost":
            session.released_at = datetime.utcnow()
        if release_reason:
            session.release_reason = release_reason
        await db.flush()
    return session


async def create_session_extension(
    db: AsyncSession,
    session_id: str,
    extended_by: int,
    old_expires_at: datetime,
    new_expires_at: datetime,
) -> SessionExtension:
    ext = SessionExtension(
        session_id=session_id,
        extended_by=extended_by,
        old_expires_at=old_expires_at,
        new_expires_at=new_expires_at,
    )
    db.add(ext)
    await db.flush()
    return ext


# --- State transitions ---


async def record_state_transition(
    db: AsyncSession,
    machine_id: str,
    from_state: str,
    to_state: str,
    reason: str | None = None,
) -> None:
    transition = MachineStateTransition(
        machine_id=machine_id,
        from_state=from_state,
        to_state=to_state,
        reason=reason,
    )
    db.add(transition)
    await db.flush()


# --- Pool events ---


async def record_pool_event(
    db: AsyncSession,
    event_type: str,
    machine_id: str | None = None,
    session_id: str | None = None,
    details: str | None = None,
) -> None:
    event = PoolEvent(
        event_type=event_type,
        machine_id=machine_id,
        session_id=session_id,
        details=details,
    )
    db.add(event)
    await db.flush()


async def list_pool_events(
    db: AsyncSession, limit: int = 100
) -> list[PoolEvent]:
    stmt = select(PoolEvent).order_by(PoolEvent.created_at.desc()).limit(limit)
    result = await db.execute(stmt)
    return list(result.scalars().all())


# --- Boot time metrics ---


async def record_boot_metric(
    db: AsyncSession,
    machine_id: str,
    region: str,
    start_requested_at: datetime,
    started_at: datetime | None = None,
    health_ok_at: datetime | None = None,
    total_ms: int | None = None,
) -> None:
    metric = BootTimeMetric(
        machine_id=machine_id,
        region=region,
        start_requested_at=start_requested_at,
        started_at=started_at,
        health_ok_at=health_ok_at,
        total_ms=total_ms,
    )
    db.add(metric)
    await db.flush()


async def get_boot_metrics(
    db: AsyncSession, limit: int = 100
) -> list[BootTimeMetric]:
    stmt = (
        select(BootTimeMetric)
        .order_by(BootTimeMetric.created_at.desc())
        .limit(limit)
    )
    result = await db.execute(stmt)
    return list(result.scalars().all())


# --- Pool config ---


async def get_pool_config(db: AsyncSession) -> PoolConfig | None:
    result = await db.execute(
        select(PoolConfig)
        .where(PoolConfig.id == 1)
        .execution_options(populate_existing=True)
    )
    return result.scalar_one_or_none()


async def upsert_pool_config(db: AsyncSession, **kwargs) -> PoolConfig:
    config = await get_pool_config(db)
    if config:
        for k, v in kwargs.items():
            if hasattr(config, k):
                setattr(config, k, v)
    else:
        config = PoolConfig(id=1, **kwargs)
        db.add(config)
    await db.flush()
    return config
