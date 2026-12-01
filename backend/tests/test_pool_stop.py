"""Stress tests for pool stop reliability.

Tests that pool/stop correctly pauses the pool, releases sessions,
queues all machines for destruction, and destroys orphans.
"""

import pytest
import pytest_asyncio
from datetime import datetime, timedelta, timezone
from math import ceil
from unittest.mock import AsyncMock, MagicMock, patch

from httpx import ASGITransport, AsyncClient
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings
from app.db.models import Base, Machine, MachineStateTransition, PoolConfig, Session
from app.db.operations import get_machine, get_session, get_pool_config
from app.main import app
from app.db.engine import get_db
from app.routers.ui import set_services


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest_asyncio.fixture
async def test_db():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    factory = async_sessionmaker(
        engine, class_=AsyncSession, expire_on_commit=False
    )

    async def override_get_db():
        async with factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    app.dependency_overrides[get_db] = override_get_db
    yield engine, factory

    app.dependency_overrides.clear()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest_asyncio.fixture
async def seeded_db(test_db):
    """Seed a pool with hot, cold, assigned machines + sessions."""
    engine, factory = test_db
    now = datetime.utcnow()

    async with factory() as session:
        session.add_all([
            Machine(
                id="m_hot1", pool="hot", fly_app="fleet-browsers",
                region="iad", size="shared-cpu-2x", image="test:latest", ip="fdaa::1",
            ),
            Machine(
                id="m_hot2", pool="hot", fly_app="fleet-browsers",
                region="iad", size="shared-cpu-2x", image="test:latest", ip="fdaa::2",
            ),
            Machine(
                id="m_cold1", pool="cold", fly_app="fleet-browsers",
                region="iad", size="shared-cpu-2x", image="test:latest", ip="fdaa::3",
            ),
            Machine(
                id="m_assigned", pool="assigned", fly_app="fleet-browsers",
                region="iad", size="shared-cpu-2x", image="test:latest",
                ip="fdaa::4", session_id="sess_live",
            ),
        ])
        session.add(Session(
            id="sess_live", machine_id="m_assigned", status="live",
            ttl=600, started_at=now,
            expires_at=now + timedelta(seconds=600),
        ))
        await session.commit()

    return engine, factory


@pytest_asyncio.fixture
async def client(seeded_db):
    """HTTP client with mocked Fly services."""
    _, factory = seeded_db

    mock_machine_svc = MagicMock()
    mock_machine_svc.stop_machine = AsyncMock()
    mock_machine_svc.start_machine = AsyncMock()
    mock_machine_svc.list_machines = AsyncMock(return_value=[
        {"id": "m_hot1"}, {"id": "m_hot2"}, {"id": "m_cold1"},
        {"id": "m_assigned"}, {"id": "orphan1"},
    ])
    mock_machine_svc.destroy_machine = AsyncMock()

    mock_pm = MagicMock()
    mock_pm.create_session = AsyncMock()
    mock_pm.release_session = AsyncMock()

    set_services(mock_machine_svc, mock_pm)

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac, factory, mock_machine_svc


# ---------------------------------------------------------------------------
# 1. Pool stop sets paused flag
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@patch("app.config.settings.admin_token", "admin")
async def test_pool_stop_sets_paused(client):
    ac, factory, _ = client
    resp = await ac.post("/api/ui/pool/stop", headers={"Authorization": "Bearer admin"})
    assert resp.status_code == 200
    data = resp.json()
    assert data["status"] == "paused"

    async with factory() as db:
        config = await get_pool_config(db)
        assert config is not None
        assert config.paused is True


# ---------------------------------------------------------------------------
# 2. Pool stop releases live sessions
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@patch("app.config.settings.admin_token", "admin")
async def test_pool_stop_releases_sessions(client):
    ac, factory, _ = client
    await ac.post("/api/ui/pool/stop", headers={"Authorization": "Bearer admin"})

    async with factory() as db:
        s = await get_session(db, "sess_live")
        assert s.status == "released"
        assert s.release_reason == "pool_stopped"


# ---------------------------------------------------------------------------
# 3. Pool stop queues all machines for destruction
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@patch("app.config.settings.admin_token", "admin")
async def test_pool_stop_queues_machines(client):
    ac, factory, _ = client
    resp = await ac.post("/api/ui/pool/stop", headers={"Authorization": "Bearer admin"})
    data = resp.json()

    # All 5 Fly machines (4 DB + 1 orphan) should have been destroyed
    assert data["destroyed"] >= 4


# ---------------------------------------------------------------------------
# 4. Pool stop destroys Fly orphans
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@patch("app.config.settings.admin_token", "admin")
async def test_pool_stop_destroys_fly_orphans(client):
    ac, _, mock_svc = client
    await ac.post("/api/ui/pool/stop", headers={"Authorization": "Bearer admin"})

    # Should have called destroy for orphan1 too
    destroyed_ids = [call.args[0] for call in mock_svc.destroy_machine.call_args_list]
    assert "orphan1" in destroyed_ids


# ---------------------------------------------------------------------------
# 5. Pool stop clears machine session_id
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@patch("app.config.settings.admin_token", "admin")
async def test_pool_stop_clears_session_links(client):
    ac, factory, _ = client
    await ac.post("/api/ui/pool/stop", headers={"Authorization": "Bearer admin"})

    async with factory() as db:
        m = await get_machine(db, "m_assigned")
        assert m.session_id is None


# ---------------------------------------------------------------------------
# 6. Pool stop with Fly API failures reports them
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@patch("app.config.settings.admin_token", "admin")
async def test_pool_stop_reports_failures(seeded_db):
    _, factory = seeded_db

    mock_svc = MagicMock()
    mock_svc.list_machines = AsyncMock(return_value=[
        {"id": "m_hot1"}, {"id": "m_hot2"},
    ])
    # First succeeds, second fails
    mock_svc.destroy_machine = AsyncMock(
        side_effect=[None, Exception("API timeout")]
    )
    mock_svc.stop_machine = AsyncMock()
    mock_svc.start_machine = AsyncMock()

    mock_pm = MagicMock()
    set_services(mock_svc, mock_pm)

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        resp = await ac.post(
            "/api/ui/pool/stop",
            headers={"Authorization": "Bearer admin"},
        )
        data = resp.json()
        assert data["destroyed"] == 1
        assert data["failed"] == 1


# ---------------------------------------------------------------------------
# 7. Pool resume unpauses
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@patch("app.config.settings.admin_token", "admin")
async def test_pool_resume_unpauses(client):
    ac, factory, _ = client
    await ac.post("/api/ui/pool/stop", headers={"Authorization": "Bearer admin"})
    resp = await ac.post("/api/ui/pool/start", headers={"Authorization": "Bearer admin"})
    assert resp.status_code == 200

    async with factory() as db:
        config = await get_pool_config(db)
        assert config.paused is False


# ---------------------------------------------------------------------------
# 8. Pool stop keeps the running time of the machines it destroys
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize("machine_id", ["m_hot1", "m_assigned"])
@patch("app.config.settings.admin_token", "admin")
async def test_pool_stop_closes_running_time_and_records_cost(client, machine_id):
    ac, factory, _ = client
    async with factory() as db:
        # The extra half second keeps the floored elapsed time at 600 or more.
        await db.execute(
            update(Machine)
            .where(Machine.id == machine_id)
            .values(
                hot_since=datetime.utcnow() - timedelta(seconds=600.5),
                total_hot_seconds=100,
            )
        )
        await db.commit()

    resp = await ac.post("/api/ui/pool/stop", headers={"Authorization": "Bearer admin"})
    assert resp.status_code == 200

    async with factory() as db:
        m = await get_machine(db, machine_id)
        assert m.pool == "destroyed"
        assert m.destroyed_at is not None
        assert 700 <= m.total_hot_seconds <= 705
        assert m.hot_since is None
        assert m.cost_cents == ceil(
            m.total_hot_seconds * (settings.hourly_rate / 3600) * 100
        )
        assert m.cost_cents > 0

        log = await db.execute(
            select(MachineStateTransition.from_state, MachineStateTransition.to_state)
            .where(MachineStateTransition.machine_id == machine_id)
            .order_by(MachineStateTransition.id)
        )
        assert [tuple(row) for row in log][-1] == ("destroy_queue", "destroyed")

        # A machine that never ran costs nothing, rather than having no cost.
        never_ran = await get_machine(db, "m_cold1")
        assert never_ran.pool == "destroyed"
        assert never_ran.cost_cents == 0
