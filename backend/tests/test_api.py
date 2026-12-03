"""Tests for API routes."""

import pytest
import pytest_asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.db.models import Base, Machine, PoolConfig, Session
from app.main import app
from app.db.engine import get_db
from app.routers.sessions import set_pool_manager
from app.routers.ui import set_services


@pytest_asyncio.fixture
async def test_db():
    """Create test database."""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    session_factory = async_sessionmaker(
        engine, class_=AsyncSession, expire_on_commit=False
    )

    async def override_get_db():
        async with session_factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    app.dependency_overrides[get_db] = override_get_db

    # Seed data
    async with session_factory() as session:
        machines = [
            Machine(
                id="m1",
                pool="hot",
                fly_app="fleet-browsers",
                region="iad",
                size="shared-cpu-2x",
                image="test:latest",
                ip="fdaa::1",
            ),
        ]
        for m in machines:
            session.add(m)
        await session.commit()

    yield engine

    app.dependency_overrides.clear()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest_asyncio.fixture
async def client(test_db):
    """Create test HTTP client."""
    # Mock pool manager
    mock_pm = MagicMock()
    mock_pm.create_session = AsyncMock(
        return_value={
            "id": "sess_test",
            "status": "live",
            "machine_id": "m1",
            "websocket_url": "ws://test",
            "viewer_url": "http://test",
            "proxy_url": "https://test.fly.dev",
            "ttl": 600,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "expires_at": datetime.now(timezone.utc).isoformat(),
        }
    )
    mock_pm.release_session = AsyncMock()
    mock_pm.extend_session = AsyncMock(
        return_value={"id": "sess_test", "new_expires_at": "2099-01-01", "ttl": 900}
    )

    mock_machine_svc = MagicMock()
    mock_machine_svc.stop_machine = AsyncMock()
    mock_machine_svc.start_machine = AsyncMock()

    set_pool_manager(mock_pm)
    set_services(mock_machine_svc, mock_pm)

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


@pytest.mark.asyncio
async def test_health(client):
    resp = await client.get("/health")
    assert resp.status_code == 200
    data = resp.json()
    assert data["status"] == "ok"


@pytest.mark.asyncio
@patch("app.config.settings.api_keys", "test-key")
async def test_create_session(client):
    resp = await client.post(
        "/sessions",
        json={"ttl": 600},
        headers={"Authorization": "Bearer test-key"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["id"] == "sess_test"
    assert data["status"] == "live"


@pytest.mark.asyncio
async def test_create_session_unauthorized(client):
    resp = await client.post("/sessions", json={"ttl": 600})
    assert resp.status_code == 401


@pytest.mark.asyncio
@patch("app.config.settings.api_keys", "test-key")
async def test_create_session_forbidden(client):
    resp = await client.post(
        "/sessions",
        json={"ttl": 600},
        headers={"Authorization": "Bearer wrong-key"},
    )
    assert resp.status_code == 403


@pytest.mark.asyncio
@patch("app.config.settings.admin_token", "admin-secret")
async def test_dashboard(client):
    resp = await client.get(
        "/api/ui/dashboard",
        headers={"Authorization": "Bearer admin-secret"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert "pool" in data
    assert "active_sessions" in data


@pytest.mark.asyncio
@patch("app.config.settings.admin_token", "admin-secret")
async def test_list_machines(client):
    resp = await client.get(
        "/api/ui/machines",
        headers={"Authorization": "Bearer admin-secret"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert isinstance(data, list)


@pytest.mark.asyncio
@patch("app.config.settings.admin_token", "admin-secret")
async def test_list_sessions_admin(client):
    resp = await client.get(
        "/api/ui/sessions",
        headers={"Authorization": "Bearer admin-secret"},
    )
    assert resp.status_code == 200
    assert isinstance(resp.json(), list)


@pytest.mark.asyncio
@patch("app.config.settings.admin_token", "admin-secret")
async def test_pool_pause_resume(client):
    # The row migration 0002 creates; create_all does not.
    async for db in app.dependency_overrides[get_db]():
        db.add(PoolConfig(id=1))
    resp = await client.post(
        "/api/ui/pool/stop",
        headers={"Authorization": "Bearer admin-secret"},
    )
    assert resp.status_code == 200

    resp = await client.post(
        "/api/ui/pool/start",
        headers={"Authorization": "Bearer admin-secret"},
    )
    assert resp.status_code == 200
