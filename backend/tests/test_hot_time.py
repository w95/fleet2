"""Stress tests for hot-time tracking accuracy.

Verifies that total_hot_seconds and hot_since are correctly managed
across every state transition path.
"""

import pytest
import pytest_asyncio
from datetime import datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.db.models import Base, Machine
from app.db.operations import finalize_destroyed, get_machine, transition_machine


async def update_machine_pool(db, machine_id, new_pool, reason=None):
    """Move a machine from whatever state it is in, through the guarded
    functions (the tests here are about running time, not the guard)."""
    machine = await get_machine(db, machine_id)
    if new_pool == "destroyed":
        result = await finalize_destroyed(db, machine_id, {machine.pool}, reason=reason)
    else:
        result = await transition_machine(
            db, machine_id, new_pool, {machine.pool}, reason=reason
        )
    assert result.applied, result
    return await get_machine(db, machine_id)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest_asyncio.fixture
async def db_engine():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield engine
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest_asyncio.fixture
async def db_session(db_engine):
    factory = async_sessionmaker(
        db_engine, class_=AsyncSession, expire_on_commit=False
    )
    async with factory() as session:
        yield session
        await session.rollback()


def _machine(mid: str, pool: str, **kw) -> Machine:
    return Machine(
        id=mid, pool=pool, fly_app="fleet-browsers", region="iad",
        size="shared-cpu-2x", image="test:latest", ip="fdaa::1", **kw,
    )


# ---------------------------------------------------------------------------
# 1. cold → hot sets hot_since
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_cold_to_hot_sets_hot_since(db_session):
    """Transitioning from cold to hot should set hot_since."""
    db_session.add(_machine("m1", "cold"))
    await db_session.flush()

    await update_machine_pool(db_session, "m1", "hot", "test")

    m = await get_machine(db_session, "m1")
    assert m.hot_since is not None
    assert m.total_hot_seconds == 0


# ---------------------------------------------------------------------------
# 2. hot → cold accumulates seconds, clears hot_since
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_hot_to_cold_accumulates(db_session):
    """hot → cold should accumulate elapsed seconds and clear hot_since."""
    hot_since = datetime.utcnow() - timedelta(seconds=60)
    db_session.add(_machine("m1", "hot", hot_since=hot_since, total_hot_seconds=0))
    await db_session.flush()

    await update_machine_pool(db_session, "m1", "cold", "test")

    m = await get_machine(db_session, "m1")
    assert m.hot_since is None
    assert m.total_hot_seconds >= 59  # ~60 seconds
    assert m.total_hot_seconds <= 62  # small tolerance


# ---------------------------------------------------------------------------
# 3. hot → assigned stays running (no accumulation yet)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_hot_to_assigned_no_accumulation(db_session):
    """hot → assigned: both are running states, hot_since should persist."""
    hot_since = datetime.utcnow() - timedelta(seconds=30)
    db_session.add(_machine("m1", "hot", hot_since=hot_since, total_hot_seconds=0))
    await db_session.flush()

    await update_machine_pool(db_session, "m1", "assigned", "test")

    m = await get_machine(db_session, "m1")
    # hot_since should still be set (still in running state)
    assert m.hot_since is not None
    assert m.total_hot_seconds == 0  # no accumulation between running states


# ---------------------------------------------------------------------------
# 4. assigned → cold accumulates
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_assigned_to_cold_accumulates(db_session):
    """assigned → cold: should accumulate running time."""
    hot_since = datetime.utcnow() - timedelta(seconds=120)
    db_session.add(_machine("m1", "assigned", hot_since=hot_since, total_hot_seconds=50))
    await db_session.flush()

    await update_machine_pool(db_session, "m1", "cold", "session_released")

    m = await get_machine(db_session, "m1")
    assert m.hot_since is None
    assert m.total_hot_seconds >= 169  # 50 + ~120


# ---------------------------------------------------------------------------
# 5. assigned → destroy_queue keeps the clock running
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_assigned_to_destroy_queue_keeps_clock_running(db_session):
    """assigned → destroy_queue: the machine may still be running until it is
    destroyed, so running time is not closed yet."""
    hot_since = datetime.utcnow() - timedelta(seconds=45)
    db_session.add(_machine("m1", "assigned", hot_since=hot_since, total_hot_seconds=100))
    await db_session.flush()

    await update_machine_pool(db_session, "m1", "destroy_queue", "health_check_failed")

    m = await get_machine(db_session, "m1")
    assert m.hot_since == hot_since
    assert m.total_hot_seconds == 100


# ---------------------------------------------------------------------------
# 6. hot → destroyed accumulates final seconds
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_hot_to_destroyed_final_accumulation(db_session):
    """hot → destroyed: should accumulate even when jumping to destroyed."""
    hot_since = datetime.utcnow() - timedelta(seconds=90)
    db_session.add(_machine("m1", "hot", hot_since=hot_since, total_hot_seconds=200))
    await db_session.flush()

    await update_machine_pool(db_session, "m1", "destroyed", "missing_from_fly")

    m = await get_machine(db_session, "m1")
    assert m.hot_since is None
    assert m.destroyed_at is not None
    assert m.total_hot_seconds >= 289  # 200 + ~90


# ---------------------------------------------------------------------------
# 7. cold → cold: no change
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_cold_to_cold_no_change(db_session):
    """cold → cold (same state): no hot tracking changes."""
    db_session.add(_machine("m1", "cold", total_hot_seconds=42))
    await db_session.flush()

    await update_machine_pool(db_session, "m1", "cold", "dead_watcher_reconcile")

    m = await get_machine(db_session, "m1")
    assert m.hot_since is None
    assert m.total_hot_seconds == 42


# ---------------------------------------------------------------------------
# 8. starting → hot sets hot_since (entering running state)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_starting_to_hot_sets_hot_since(db_session):
    """starting → hot: entering running state should set hot_since."""
    db_session.add(_machine("m1", "starting"))
    await db_session.flush()

    await update_machine_pool(db_session, "m1", "hot", "replenisher_warm")

    m = await get_machine(db_session, "m1")
    assert m.hot_since is not None
    assert m.total_hot_seconds == 0


# ---------------------------------------------------------------------------
# 9. Full lifecycle: cold → hot → assigned → cold → hot → destroyed
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_full_lifecycle_accumulation(db_session):
    """Track hot time across a full machine lifecycle with reuse."""
    import time

    db_session.add(_machine("m1", "cold", total_hot_seconds=0))
    await db_session.flush()

    # Phase 1: cold → hot (machine warmed)
    await update_machine_pool(db_session, "m1", "hot", "replenisher")
    m = await get_machine(db_session, "m1")
    assert m.hot_since is not None
    phase1_hot_since = m.hot_since

    # Simulate some time passing by backdating hot_since
    m.hot_since = datetime.utcnow() - timedelta(seconds=10)
    await db_session.flush()

    # Phase 2: hot → assigned (session claimed)
    await update_machine_pool(db_session, "m1", "assigned", "session_claim")
    m = await get_machine(db_session, "m1")
    assert m.hot_since is not None  # still tracking — still running
    assert m.total_hot_seconds == 0  # not accumulated yet

    # Simulate session running for 30 seconds
    m.hot_since = datetime.utcnow() - timedelta(seconds=40)
    await db_session.flush()

    # Phase 3: assigned → cold (session released)
    await update_machine_pool(db_session, "m1", "cold", "session_released")
    m = await get_machine(db_session, "m1")
    assert m.hot_since is None
    assert m.total_hot_seconds >= 39  # ~40 seconds from phase 1+2

    first_accumulation = m.total_hot_seconds

    # Phase 4: cold → hot (warmed again)
    await update_machine_pool(db_session, "m1", "hot", "replenisher")
    m = await get_machine(db_session, "m1")
    assert m.hot_since is not None

    m.hot_since = datetime.utcnow() - timedelta(seconds=20)
    await db_session.flush()

    # Phase 5: hot → destroyed
    await update_machine_pool(db_session, "m1", "destroyed", "pool_stopped")
    m = await get_machine(db_session, "m1")
    assert m.hot_since is None
    assert m.total_hot_seconds >= first_accumulation + 19  # added ~20 more
    assert m.destroyed_at is not None


# ---------------------------------------------------------------------------
# 10. Machine without hot_since transitioning out of hot
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_hot_to_cold_without_hot_since(db_session):
    """hot → cold with hot_since=None (legacy data): no crash, no change."""
    db_session.add(_machine("m1", "hot", hot_since=None, total_hot_seconds=50))
    await db_session.flush()

    await update_machine_pool(db_session, "m1", "cold", "test")

    m = await get_machine(db_session, "m1")
    assert m.total_hot_seconds == 50  # unchanged (no hot_since to calculate from)
    assert m.hot_since is None
