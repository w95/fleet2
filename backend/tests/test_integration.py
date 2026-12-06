"""Integration tests with real Fly.io machine deployments.

These tests create REAL Fly machines and exercise the full session lifecycle.
They require FLY_API_TOKEN to be set (via env var or backend/.env).

Run with: pytest -m integration -v
Skip with: pytest -m "not integration"

WARNING: These tests create Fly machines that cost money (~$0.001 per run).
"""

import asyncio
import logging
import uuid

import httpx
import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings
from app.db.models import Base
from app.db.operations import create_machine_record
from app.services.machine_service import MachineService
from app.services.proxy_service import ProxyService
from app.services.session_service import SessionService

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Skip when no Fly token
# ---------------------------------------------------------------------------

requires_fly_token = pytest.mark.skipif(
    not settings.fly_api_token,
    reason="FLY_API_TOKEN not set; skipping integration tests",
)

# Transient HTTP errors worth retrying
_RETRYABLE = (httpx.ReadTimeout, httpx.ConnectTimeout, httpx.ConnectError)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

async def _retry(coro_fn, retries=3, delay=5, retry_status=(502, 429)):
    """Call an async function with retries on transient errors."""
    last_err = None
    for attempt in range(retries):
        try:
            return await coro_fn()
        except _RETRYABLE as e:
            last_err = e
            logger.info(f"Retry {attempt+1}/{retries} after {type(e).__name__}")
        except httpx.HTTPStatusError as e:
            if e.response.status_code in retry_status:
                last_err = e
                logger.info(
                    f"Retry {attempt+1}/{retries} after HTTP {e.response.status_code}"
                )
            else:
                raise
        if attempt < retries - 1:
            await asyncio.sleep(delay)
    raise last_err  # type: ignore[misc]


async def _wait_for_state_long(machine_svc, machine_id, state, timeout=120):
    """Wait for a machine state, handling Fly's 60s max wait timeout.

    The Fly API /wait endpoint only accepts timeout <= 60s.  For longer
    overall waits, we poll in 60s chunks.
    """
    remaining = timeout
    while remaining > 0:
        chunk = min(remaining, 60)
        reached = await machine_svc.wait_for_state(machine_id, state, timeout=chunk)
        if reached:
            return True
        remaining -= chunk
    return False


async def _wait_for_health(session_svc, machine_ip, machine_id, timeout=90):
    """Poll Steel Browser /v1/health until 200 or timeout."""
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        try:
            base = session_svc._base_url(machine_ip, machine_id)
            resp = await session_svc.client.get(
                f"{base}/v1/health",
                headers=session_svc._headers(machine_id),
                timeout=10.0,
            )
            if resp.status_code == 200:
                return True
        except Exception:
            pass
        await asyncio.sleep(3)
    return False


async def _stop_and_wait(machine_svc, machine_id, timeout=120):
    """Stop a machine with a short kill grace period and poll until stopped.

    Steel Browser (Chromium) can take >90s to gracefully shut down with
    the default SIGTERM. We send stop with a 10s grace period so Fly
    sends SIGKILL after that.

    NOTE: Fly's /wait?state=stopped returns 400, so we poll get_machine.
    """
    resp = await machine_svc.client.post(
        machine_svc._url(f"machines/{machine_id}/stop"),
        json={"timeout": "10s"},
        headers=machine_svc._headers(),
        timeout=60.0,
    )
    resp.raise_for_status()

    # Poll until stopped (Fly /wait doesn't support state=stopped reliably)
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        try:
            info = await machine_svc.get_machine(machine_id)
            state = info.get("state", "")
            if state == "stopped":
                return True
            if state == "destroyed":
                return True  # already gone
            logger.info(f"Waiting for stop: {machine_id} state={state}")
        except Exception as e:
            logger.warning(f"Error polling machine state: {e}")
        await asyncio.sleep(3)
    return False


async def _force_destroy(machine_svc, machine_id):
    """Force-destroy with retry (best-effort)."""
    for attempt in range(3):
        try:
            await machine_svc.destroy_machine(machine_id)
            return
        except Exception:
            if attempt < 2:
                await asyncio.sleep(3)


# ---------------------------------------------------------------------------
# Fixtures  (all function-scoped to avoid event loop binding issues)
# ---------------------------------------------------------------------------

@pytest_asyncio.fixture
async def real_http_client():
    """Real httpx client with generous timeouts for Fly API."""
    timeout = httpx.Timeout(60.0, connect=30.0)
    async with httpx.AsyncClient(timeout=timeout) as client:
        yield client


@pytest_asyncio.fixture
async def machine_svc(real_http_client):
    return MachineService(http_client=real_http_client)


@pytest_asyncio.fixture
async def session_svc(real_http_client):
    return SessionService(http_client=real_http_client)


@pytest_asyncio.fixture
async def proxy_svc(machine_svc):
    return ProxyService(machine_svc=machine_svc)


@pytest_asyncio.fixture
async def integration_db():
    """In-memory SQLite for DB operations during integration tests."""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(
        engine, class_=AsyncSession, expire_on_commit=False
    )
    async with factory() as session:
        yield session
        await session.rollback()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest_asyncio.fixture
async def fly_machine(machine_svc):
    """Factory that creates real Fly machines and guarantees cleanup.

    Every machine created through this fixture is force-destroyed in the
    finalizer, even if the test fails mid-way.
    """
    created_ids: list[str] = []

    async def _create(name: str = "integ-test"):
        unique_name = f"{name}-{uuid.uuid4().hex[:8]}"
        result = await _retry(
            lambda n=unique_name: machine_svc.create_machine(name=n)
        )
        created_ids.append(result["id"])
        return result

    yield _create

    # Safety-net cleanup: force-destroy all machines we created
    for mid in created_ids:
        await _force_destroy(machine_svc, mid)


# ---------------------------------------------------------------------------
# 1. Create and immediately destroy (never starts — nearly free)
# ---------------------------------------------------------------------------

@pytest.mark.integration
@pytest.mark.asyncio
@requires_fly_token
async def test_create_and_destroy(machine_svc, fly_machine):
    """Create a machine and immediately force-destroy it."""
    result = await fly_machine(name="integ-test-cleanup")
    machine_id = result["id"]
    assert machine_id

    # Immediately destroy without starting
    await _retry(lambda: machine_svc.destroy_machine(machine_id))

    # Verify it's gone (may briefly return state=destroyed)
    await asyncio.sleep(2)
    try:
        info = await machine_svc.get_machine(machine_id)
        assert info.get("state") == "destroyed"
    except httpx.HTTPStatusError as e:
        assert e.response.status_code == 404


# ---------------------------------------------------------------------------
# 2. Full machine lifecycle: create → wait → stop → start → stop → destroy
# ---------------------------------------------------------------------------

@pytest.mark.integration
@pytest.mark.asyncio
@requires_fly_token
async def test_fly_machine_lifecycle(machine_svc, fly_machine):
    """Exercise the complete Fly machine lifecycle.

    Fly auto-starts machines on create, so we verify the initial start,
    then test the cold→hot→cold cycle (stop → start → stop).
    """
    # Create (Fly auto-starts the machine)
    result = await fly_machine(name="integ-test-lifecycle")
    machine_id = result["id"]
    assert "id" in result

    # Wait for auto-start to complete
    started = await _wait_for_state_long(machine_svc, machine_id, "started", 120)
    assert started, "Machine did not reach 'started' state after creation"

    # Verify running
    info = await machine_svc.get_machine(machine_id)
    assert info["state"] == "started"

    # Stop → cold
    stopped = await _stop_and_wait(machine_svc, machine_id)
    assert stopped, "Machine did not stop"

    # Start from cold → hot
    await _retry(lambda: machine_svc.start_machine(machine_id))
    restarted = await _wait_for_state_long(machine_svc, machine_id, "started", 120)
    assert restarted, "Machine did not restart from cold"

    # Stop again → cold
    stopped_again = await _stop_and_wait(machine_svc, machine_id)
    assert stopped_again, "Machine did not stop again"

    # Destroy (fixture finalizer is safety net)
    await _force_destroy(machine_svc, machine_id)


# ---------------------------------------------------------------------------
# 3. Steel Browser health check
# ---------------------------------------------------------------------------

@pytest.mark.integration
@pytest.mark.asyncio
@requires_fly_token
async def test_steel_health_check(machine_svc, session_svc, fly_machine):
    """Verify Steel Browser /v1/health returns 200 after machine starts."""
    result = await fly_machine(name="integ-test-health")
    machine_id = result["id"]
    machine_ip = result.get("private_ip", "")

    # Wait for auto-start after creation
    started = await _wait_for_state_long(machine_svc, machine_id, "started", 120)
    assert started, "Machine did not start"

    # Poll health endpoint (via proxy domain)
    healthy = await _wait_for_health(
        session_svc, machine_ip, machine_id, timeout=90
    )
    assert healthy, "Steel Browser /v1/health never returned 200"

    # Cleanup
    await _force_destroy(machine_svc, machine_id)


# ---------------------------------------------------------------------------
# 4. Full session lifecycle: machine + Steel session + proxy
# ---------------------------------------------------------------------------

@pytest.mark.integration
@pytest.mark.asyncio
@requires_fly_token
async def test_full_session_lifecycle(
    machine_svc, session_svc, proxy_svc, fly_machine, integration_db
):
    """End-to-end: create machine, Steel session, proxy, release, destroy."""
    # 1. Create machine
    result = await fly_machine(name="integ-test-session")
    machine_id = result["id"]
    machine_ip = result.get("private_ip", "")

    # 2. Record in DB
    await create_machine_record(
        integration_db,
        machine_id=machine_id,
        fly_app=settings.fly_browser_app,
        region=settings.default_region,
        size=settings.machine_size,
        image=settings.browser_image,
        ip=machine_ip,
        pool="cold",
    )

    # 3. Wait for auto-start after creation + health
    started = await _wait_for_state_long(machine_svc, machine_id, "started", 120)
    assert started, "Machine did not start"

    healthy = await _wait_for_health(
        session_svc, machine_ip, machine_id, timeout=90
    )
    assert healthy, "Steel Browser health check never passed"

    # 4. Create Steel Browser session (retry on transient errors)
    session_id = f"integ_sess_{uuid.uuid4().hex[:8]}"
    steel_session = await _retry(
        lambda: session_svc.create_steel_session(
            machine_ip=machine_ip,
            session_id=session_id,
            machine_id=machine_id,
        ),
        retries=5,
        delay=5,
    )
    assert steel_session and "id" in steel_session, (
        f"Steel session response missing 'id': {steel_session}"
    )
    steel_session_id = steel_session["id"]

    # Verify connection URLs are present
    has_ws = steel_session.get("websocketUrl") or steel_session.get("websocket_url")
    assert has_ws, f"No websocket URL in Steel session: {steel_session}"

    # 5. Register proxy (uncordon + metadata) — best-effort, 429 is OK
    try:
        await proxy_svc.register_session(machine_id, session_id)
    except httpx.HTTPStatusError as e:
        if e.response.status_code != 429:
            raise
        logger.warning("Proxy register got 429, continuing")

    # 6. Verify session is retrievable
    fetched = await _retry(
        lambda: session_svc.get_steel_session(
            machine_ip, steel_session_id, machine_id
        )
    )
    assert fetched is not None, "Could not retrieve Steel session"
    assert fetched["id"] == steel_session_id

    # 7. Release: delete Steel session + unregister proxy (best-effort)
    try:
        await session_svc.delete_steel_session(
            machine_ip, steel_session_id, machine_id
        )
    except Exception:
        pass  # Session may already be gone

    try:
        await proxy_svc.unregister_session(machine_id)
    except Exception:
        pass

    # 8. Stop and verify
    stopped = await _stop_and_wait(machine_svc, machine_id)
    assert stopped, "Machine did not stop after session release"

    # 9. Destroy (fixture finalizer is safety net)
    await _force_destroy(machine_svc, machine_id)
