"""Test fixtures for the Fleet backend."""

import asyncio
import os

# DATABASE_URL is required (app/config.py) and the app's engine is built
# from it at import, so it is set here, before any test imports the app.
# Unit tests need no database and must never reach one by accident, so
# this is a literal loopback address on port 1, where nothing listens: no
# name to resolve (a DNS search domain cannot turn it into a real host) and
# no default port. A test that wrongly uses the app's engine is refused at
# once instead of finding whatever database runs locally. It replaces any
# DATABASE_URL in the environment or backend/.env (the environment wins
# over .env). The Postgres tier uses TEST_DATABASE_URL and engines of its
# own.
UNIT_TEST_DATABASE_URL = "postgresql+asyncpg://unit:tests@127.0.0.1:1/no_database"
os.environ["DATABASE_URL"] = UNIT_TEST_DATABASE_URL
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.db.models import Base, Machine, PoolConfig, Session

_PG_TIER_DIR = (Path(__file__).parent / "pg").resolve()


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config, items):
    """Every test under tests/pg/ belongs to the postgres tier.

    Runs before marker selection, so `-m postgres` selects these tests and
    the default `-m "not ... postgres"` leaves them out, whether or not a
    module remembers to set the marker itself.
    """
    for item in items:
        if item.path.resolve().is_relative_to(_PG_TIER_DIR):
            item.add_marker(pytest.mark.postgres)


@pytest.fixture(scope="session")
def event_loop():
    """Create an event loop for the test session."""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.fixture(autouse=True)
def _not_on_fly(request, monkeypatch):
    """Unit tests run as a local deployment unless they opt in to Fly.

    FLY_APP_NAME changes behaviour (session creation requires a proxy domain
    on Fly), so an inherited value must not leak into the unit tests.
    Integration tests keep the real environment.
    """
    if "integration" not in request.keywords:
        monkeypatch.delenv("FLY_APP_NAME", raising=False)


@pytest.fixture(autouse=True)
def _quick_health_probes(monkeypatch):
    """The pause between two failed browser health probes, shortened so a
    test whose browser boots over a few probes does not wait seconds of real
    time. Tests of the pause itself set it back."""
    from app.workers import phases

    monkeypatch.setattr(phases, "BROWSER_HEALTH_INTERVAL_SECONDS", 0.01)
    # And the settle once the checks pass (tests of the settle set it back).
    monkeypatch.setattr(phases, "READY_SETTLE_SECONDS", 0)


@pytest_asyncio.fixture
async def db_engine():
    """Create an in-memory SQLite async engine for testing."""
    engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        echo=False,
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        # Migration 0002 guarantees this row and the code fails closed
        # without it; create_all does not make it.
        await conn.execute(insert(PoolConfig).values(id=1))
    yield engine
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest_asyncio.fixture
async def db_session(db_engine):
    """Create a test database session."""
    session_factory = async_sessionmaker(
        db_engine, class_=AsyncSession, expire_on_commit=False
    )
    async with session_factory() as session:
        yield session
        await session.rollback()


@pytest_asyncio.fixture
async def session_factory(db_engine):
    """The factory the code under test is given: sessions of the same
    in-memory database ``db_session`` uses."""
    return async_sessionmaker(db_engine, class_=AsyncSession, expire_on_commit=False)


@pytest_asyncio.fixture
async def seed_machines(db_session: AsyncSession):
    """Seed some test machines."""
    machines = [
        Machine(
            id="m_hot1",
            pool="hot",
            fly_app="fleet-browsers",
            region="iad",
            size="shared-cpu-2x",
            image="registry.fly.io/fleet/steel-browser:latest",
            ip="fdaa::1",
        ),
        Machine(
            id="m_hot2",
            pool="hot",
            fly_app="fleet-browsers",
            region="iad",
            size="shared-cpu-2x",
            image="registry.fly.io/fleet/steel-browser:latest",
            ip="fdaa::2",
        ),
        Machine(
            id="m_cold1",
            pool="cold",
            fly_app="fleet-browsers",
            region="iad",
            size="shared-cpu-2x",
            image="registry.fly.io/fleet/steel-browser:latest",
            ip="fdaa::3",
        ),
        Machine(
            id="m_assigned",
            pool="assigned",
            fly_app="fleet-browsers",
            region="iad",
            size="shared-cpu-2x",
            image="registry.fly.io/fleet/steel-browser:latest",
            ip="fdaa::4",
            session_id="sess_test1",
        ),
    ]
    for m in machines:
        db_session.add(m)
    await db_session.flush()
    return machines


@pytest_asyncio.fixture
async def seed_sessions(db_session: AsyncSession, seed_machines):
    """Seed test sessions."""
    now = datetime.now(timezone.utc)
    sessions = [
        Session(
            id="sess_test1",
            machine_id="m_assigned",
            status="live",
            ttl=600,
            started_at=now,
            expires_at=now + timedelta(seconds=600),
        ),
    ]
    for s in sessions:
        db_session.add(s)
    await db_session.flush()
    return sessions


@pytest.fixture
def mock_machine_svc():
    """Mock MachineService."""
    svc = MagicMock()
    svc.create_machine = AsyncMock(
        return_value={
            "id": "m_new",
            "private_ip": "fdaa::99",
            "state": "created",
        }
    )
    svc.start_machine = AsyncMock()
    svc.stop_machine = AsyncMock()
    svc.destroy_machine = AsyncMock()
    svc.get_machine = AsyncMock(return_value={"id": "m_1", "state": "started"})
    svc.list_machines = AsyncMock(return_value=[])
    svc.wait_for_state = AsyncMock(return_value=True)
    svc.set_metadata = AsyncMock()
    svc.cordon = AsyncMock()
    svc.uncordon = AsyncMock()
    svc.update_machine = AsyncMock()
    # What a read by ID reports: "stopped" once a stop was sent to the
    # machine (what a stop poll waits for), "started" if it was started or
    # never touched (what a session's hot claim checks). Tests override it
    # where they need another answer. An un-mocked find_machine would make a
    # poll spin.
    from tests.worker_support import boot_browser, last_power_call

    async def find(machine_id):
        stopped = last_power_call(svc, machine_id) == "stop_machine"
        return {
            "id": machine_id,
            "state": "stopped" if stopped else "started",
            "private_ip": "fdaa::1",
        }

    svc.find_machine = AsyncMock(side_effect=find)
    # The browser answers its health check once a start was sent (see
    # boot_browser for a boot that takes some probes).
    return boot_browser(svc)


@pytest.fixture
def mock_session_svc():
    """Mock SessionService."""
    svc = MagicMock()
    svc.create_steel_session = AsyncMock(
        return_value={
            "id": "steel_sess_1",
            "websocketUrl": "ws://localhost:3000",
            "viewerUrl": "http://localhost:3000/v1/sessions/debug",
        }
    )
    svc.delete_steel_session = AsyncMock()
    return svc


@pytest.fixture
def mock_proxy_svc(mock_machine_svc):
    """Mock ProxyService whose registration steps are the real ones over the
    mocked Fly service: uncordon is required, so a mock without steps would
    fail every allocation."""
    from app.services.proxy_service import ProxyService

    svc = MagicMock()
    svc.register_session = AsyncMock()
    svc.unregister_session = AsyncMock()
    svc.registration_steps = ProxyService(mock_machine_svc).registration_steps
    svc.get_proxy_url = MagicMock(return_value="https://fleet-browsers.fly.dev")
    return svc


@pytest.fixture
def pool_config():
    """Default pool config."""
    return PoolConfig(
        id=1,
        desired_pool_size=20,
        warm_pool_min=5,
        max_burst_size=5,
        default_region="iad",
        machine_size="shared-cpu-2x",
        machine_memory_mb=2048,
        browser_image="registry.fly.io/fleet/steel-browser:latest",
        paused=False,
    )
