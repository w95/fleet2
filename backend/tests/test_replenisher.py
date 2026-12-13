"""Stress tests for replenisher pause guard.

Verifies that the replenisher respects the paused flag at every step,
preventing machine creation/start during pool stop.
"""

import pytest

from tests.worker_support import boot_browser
import pytest_asyncio
from unittest.mock import AsyncMock, MagicMock, patch, call

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.db.models import Base, Machine, PoolConfig
from app.db.operations import (
    count_machines_by_pool,
    get_pool_config,
    list_machines,
    upsert_pool_config,
)
from tests.leader_support import AlwaysLeads


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest_asyncio.fixture
async def db_engine():
    engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        echo=False,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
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


@pytest_asyncio.fixture
async def session_factory(db_engine):
    return async_sessionmaker(
        db_engine, class_=AsyncSession, expire_on_commit=False
    )


def _machine(mid: str, pool: str) -> Machine:
    return Machine(
        id=mid, pool=pool, fly_app="fleet-browsers", region="iad",
        size="shared-cpu-2x", image="test:latest", ip="fdaa::1",
    )


def _creation_svc(create: AsyncMock) -> MagicMock:
    """A mocked Fly service for which a creation completes: the machine
    boots, stops, takes its update and reads back as stopped."""
    svc = MagicMock()
    svc.create_machine = create
    svc.wait_for_state = AsyncMock(return_value=True)
    svc.stop_machine = AsyncMock()
    svc.update_machine = AsyncMock()
    svc.find_machine = AsyncMock(return_value={"id": "m", "state": "stopped"})
    return svc


class _BreakLoop(BaseException):
    """Custom exception to break out of infinite worker loops in tests.

    Inherits from BaseException (not Exception) so it is NOT caught by
    ``except Exception`` guards inside the worker loops.
    """
    pass


@pytest.fixture(autouse=True)
def _one_warm_up_at_a_time(monkeypatch):
    """These tests share one in-memory SQLite connection (StaticPool), which
    cannot serve two transactions at once; concurrent warm-ups are tested in
    test_replenisher_flows.py and the Postgres tier."""
    from app.workers import replenisher

    monkeypatch.setattr(replenisher, "WARM_CONCURRENCY", 1)


async def _run_replenisher_once(session_factory, machine_svc):
    """Run one iteration of the replenisher loop."""
    from app.workers.replenisher import replenisher_loop

    async def _mock_sleep(seconds):
        """Only break the main loop sleep (10s); skip rate-limit sleeps (1s)."""
        if seconds >= 10:
            raise _BreakLoop

    with patch("app.workers.replenisher.async_session_factory", session_factory):
        with patch("app.workers.replenisher.asyncio.sleep", side_effect=_mock_sleep):
            try:
                await replenisher_loop(machine_svc, leadership=AlwaysLeads())
            except _BreakLoop:
                pass


# ---------------------------------------------------------------------------
# 1. Paused pool → replenisher does nothing
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_paused_pool_no_creation(db_session, session_factory):
    """When pool is paused, replenisher should not create any machines."""
    # Set pool as paused with desired_pool_size=20 (needs machines)
    db_session.add(PoolConfig(
        id=1, desired_pool_size=20, warm_pool_min=5, max_burst_size=5,
        default_region="iad", machine_size="shared-cpu-2x",
        machine_memory_mb=2048, browser_image="test:latest", paused=True,
    ))
    await db_session.commit()

    svc = MagicMock()
    svc.create_machine = AsyncMock()
    svc.start_machine = AsyncMock()

    await _run_replenisher_once(session_factory, svc)

    svc.create_machine.assert_not_called()
    svc.start_machine.assert_not_called()


# ---------------------------------------------------------------------------
# 2. Pause during creation loop → stops creating
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_pause_mid_creation_stops(db_session, session_factory):
    """If pause is set between machine creations, stop immediately."""
    # Start unpaused, need machines
    db_session.add(PoolConfig(
        id=1, desired_pool_size=5, warm_pool_min=0, max_burst_size=5,
        default_region="iad", machine_size="shared-cpu-2x",
        machine_memory_mb=2048, browser_image="test:latest", paused=False,
    ))
    await db_session.commit()

    call_count = 0

    async def create_and_pause(*args, **kwargs):
        nonlocal call_count
        call_count += 1
        # After first creation, set paused=True to simulate pool/stop race
        if call_count == 1:
            async with session_factory() as db:
                await upsert_pool_config(db, paused=True)
                await db.commit()
        return {"id": f"m_new_{call_count}", "private_ip": "fdaa::99"}

    svc = _creation_svc(AsyncMock(side_effect=create_and_pause))

    await _run_replenisher_once(session_factory, svc)

    # Should have created exactly 1 machine before pause kicked in
    assert call_count == 1


# ---------------------------------------------------------------------------
# 3. Pause during warm-up loop → stops starting
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_pause_mid_warmup_stops(db_session, session_factory):
    """If pause is set between machine starts, stop immediately."""
    # Pool has cold machines that need warming
    db_session.add(PoolConfig(
        id=1, desired_pool_size=5, warm_pool_min=3, max_burst_size=5,
        default_region="iad", machine_size="shared-cpu-2x",
        machine_memory_mb=2048, browser_image="test:latest", paused=False,
    ))
    for i in range(5):
        db_session.add(_machine(f"m_cold_{i}", "cold"))
    await db_session.commit()

    start_count = 0

    async def start_and_pause(machine_id):
        nonlocal start_count
        start_count += 1
        if start_count == 1:
            async with session_factory() as db:
                await upsert_pool_config(db, paused=True)
                await db.commit()

    svc = MagicMock()
    svc.create_machine = AsyncMock()
    svc.start_machine = AsyncMock(side_effect=start_and_pause)
    svc.wait_for_state = AsyncMock(return_value=True)

    await _run_replenisher_once(session_factory, svc)

    # Should have started exactly 1 machine before pause
    assert start_count == 1


# ---------------------------------------------------------------------------
# 4. Normal operation: creates machines when below desired
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_creates_machines_when_needed(db_session, session_factory):
    """Unpaused pool below desired size → creates machines."""
    db_session.add(PoolConfig(
        id=1, desired_pool_size=3, warm_pool_min=0, max_burst_size=2,
        default_region="iad", machine_size="shared-cpu-2x",
        machine_memory_mb=2048, browser_image="test:latest", paused=False,
    ))
    await db_session.commit()

    create_count = 0

    async def mock_create(*args, **kwargs):
        nonlocal create_count
        create_count += 1
        return {"id": f"m_new_{create_count}", "private_ip": "fdaa::99"}

    svc = _creation_svc(AsyncMock(side_effect=mock_create))

    await _run_replenisher_once(session_factory, svc)

    # max_burst=2, needed=3, should create min(3,2)=2
    assert create_count == 2


# ---------------------------------------------------------------------------
# 5. Normal operation: warms cold machines when hot count low
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_warms_cold_machines(db_session, session_factory):
    """Unpaused pool with cold machines but low hot count → starts them."""
    db_session.add(PoolConfig(
        id=1, desired_pool_size=5, warm_pool_min=3, max_burst_size=5,
        default_region="iad", machine_size="shared-cpu-2x",
        machine_memory_mb=2048, browser_image="test:latest", paused=False,
    ))
    # 5 total: 1 hot + 4 cold → need 2 more hot (warm_min=3)
    db_session.add(_machine("m_hot1", "hot"))
    for i in range(4):
        db_session.add(_machine(f"m_cold_{i}", "cold"))
    await db_session.commit()

    svc = MagicMock()
    svc.create_machine = AsyncMock()
    svc.start_machine = AsyncMock()
    svc.wait_for_state = AsyncMock(return_value=True)
    boot_browser(svc)

    await _run_replenisher_once(session_factory, svc)

    # Should have started 2 cold machines (warm_min=3, hot=1, need 2)
    assert svc.start_machine.call_count == 2


# ---------------------------------------------------------------------------
# 6. No pool config → uses settings defaults
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_no_config_creates_nothing(db_session, session_factory, caplog):
    """No pool_config row: nothing is created (the pause check requires the
    row, like the shared lock does), an error is logged, and no machine is
    registered. Two cycles, as the reviewer ran them."""
    import logging

    svc = _creation_svc(
        AsyncMock(return_value={"id": "m1", "private_ip": "fdaa::1"})
    )

    with caplog.at_level(logging.ERROR):
        await _run_replenisher_once(session_factory, svc)
        await _run_replenisher_once(session_factory, svc)

    svc.create_machine.assert_not_called()
    assert any("pool_config" in r.getMessage() for r in caplog.records)
    assert await list_machines(db_session) == []
    svc.stop_machine.assert_not_called()
    svc.update_machine.assert_not_called()
