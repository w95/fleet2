"""Security regression tests.

Covers:
- path traversal through the SPA catch-all route, and how the SPA is mounted
- authentication and machine-binding checks on the internal resolve API
- per-API-key ownership of sessions on the public API
- session ID entropy (the ID is the only credential at the proxy)
"""

import re
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app import main as main_module
from app.db.engine import get_db
from app.db.models import Base, Machine, Session
from app.db.operations import create_machine_record
from app.main import app
from app.routers.sessions import set_pool_manager
from app.routers.ui import set_services
from app.services.pool_manager import RELEASED, PoolManager, ReleaseResult

INTERNAL_TOKEN = "internal-secret"
INTERNAL_AUTH = {"Authorization": f"Bearer {INTERNAL_TOKEN}"}
KEY_A = {"Authorization": "Bearer key-a"}
KEY_B = {"Authorization": "Bearer key-b"}


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def factory():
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
    yield session_factory

    app.dependency_overrides.clear()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


def _machine(machine_id: str, pool: str, session_id: str | None = None) -> Machine:
    return Machine(
        id=machine_id,
        pool=pool,
        fly_app="fleet-browsers",
        region="iad",
        size="shared-cpu-2x",
        image="test:latest",
        ip="fdaa::1",
        session_id=session_id,
    )


def _session(
    session_id: str,
    machine_id: str | None,
    status: str = "live",
    api_key: str | None = "key-a",
) -> Session:
    now = datetime.utcnow()
    return Session(
        id=session_id,
        machine_id=machine_id,
        status=status,
        api_key=api_key,
        ttl=600,
        started_at=now,
        expires_at=now + timedelta(seconds=600),
    )


@pytest_asyncio.fixture
async def seeded(factory):
    """Sessions and machines covering every resolve / ownership case."""
    async with factory() as db:
        db.add_all(
            [
                # Live session correctly bound to its machine.
                _machine("m_live", "assigned", session_id="s_live"),
                _session("s_live", "m_live"),
                # Released session; its machine went back to the cold pool.
                _machine("m_cold", "cold"),
                _session("s_released", "m_cold", status="released"),
                # Stale "live" session whose machine now serves another session.
                _machine("m_reused", "assigned", session_id="s_other"),
                _session("s_stale", "m_reused"),
                _session("s_other", "m_reused", api_key="key-b"),
                # Stale "live" session whose machine is no longer assigned.
                _machine("m_stopped", "cold"),
                _session("s_unassigned", "m_stopped"),
            ]
        )
        await db.commit()
    return factory


@pytest_asyncio.fixture
async def client(seeded):
    mock_pm = MagicMock()
    mock_pm.release_session = AsyncMock(return_value=ReleaseResult(RELEASED))
    mock_pm.extend_session = AsyncMock(
        return_value={"id": "s_live", "new_expires_at": "2099-01-01", "ttl": 900}
    )
    set_pool_manager(mock_pm)

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        ac.mock_pm = mock_pm
        yield ac


# ---------------------------------------------------------------------------
# Path traversal (SPA catch-all)
# ---------------------------------------------------------------------------
#
# The dashboard bundle only exists in the image, so these tests build their own
# static directory. Real files sit outside it wherever an escape points: a
# broken containment check then leaks something the tests can see.

SECRET = "SENTINEL-outside-the-static-root"
INDEX_HTML = "<!doctype html><title>spa shell</title>"
ASSET_JS = "console.log('spa asset');"

# Enough ".." to reach the filesystem root from any temporary directory.
TO_ROOT = "../" * 40


@pytest.fixture
def static_dir(tmp_path):
    """A bundle in tmp_path/static, with files and symlinks around it."""
    (tmp_path / "app").mkdir()
    (tmp_path / "app" / "config.py").write_text(f"# {SECRET} config\n")
    (tmp_path / "requirements.txt").write_text(f"# {SECRET} requirements\n")

    root = tmp_path / "static"
    (root / "assets").mkdir(parents=True)
    (root / "index.html").write_text(INDEX_HTML)
    (root / "assets" / "app.js").write_text(ASSET_JS)

    # Symlinks inside the bundle that point out of it.
    for parent in (root, root / "assets"):
        (parent / "leak.txt").symlink_to(tmp_path / "requirements.txt")
        (parent / "leakdir").symlink_to(tmp_path / "app", target_is_directory=True)
    return root


@pytest_asyncio.fixture
async def spa_client(static_dir):
    spa = FastAPI()
    assert main_module.mount_spa(spa, static_dir) is True
    transport = ASGITransport(app=spa)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


@pytest.mark.parametrize(
    "path",
    [
        "../app/config.py",
        "../requirements.txt",
        TO_ROOT + "etc/hosts",
        "/etc/hosts",
        "assets/../../app/config.py",
        # Symlinks: to a file, and through a directory.
        "leak.txt",
        "leakdir/config.py",
        "assets/leak.txt",
        "assets/leakdir/config.py",
    ],
)
def test_static_path_rejects_escapes(static_dir, path):
    # The target is a real file, so only the containment check can refuse it.
    assert (static_dir / path).is_file()

    assert main_module._safe_static_path(static_dir, path) is None


def test_static_path_rejects_nul_byte(static_dir):
    assert main_module._safe_static_path(static_dir, "\x00") is None


def test_static_path_allows_real_assets(static_dir):
    def resolve(path):
        return main_module._safe_static_path(static_dir, path)

    assert resolve("index.html") == (static_dir / "index.html").resolve()
    assert resolve("assets/app.js") == (static_dir / "assets" / "app.js").resolve()
    # Directories and missing files are not servable.
    assert resolve("assets") is None
    assert resolve("nope.txt") is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url",
    [
        "/%2e%2e/requirements.txt",
        "/%2e%2e/app/config.py",
        "/leak.txt",
        "/leakdir/config.py",
    ],
)
async def test_spa_route_does_not_serve_files_outside_static(spa_client, url):
    resp = await spa_client.get(url)

    # Falls back to the SPA shell instead of leaking the file.
    assert resp.status_code == 200
    assert "text/html" in resp.headers["content-type"]
    assert resp.text == INDEX_HTML


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url",
    [
        "/assets/%2e%2e/%2e%2e/requirements.txt",
        "/assets/%2e%2e/%2e%2e/app/config.py",
        "/assets/leak.txt",
        "/assets/leakdir/config.py",
    ],
)
async def test_assets_mount_does_not_serve_files_outside_static(spa_client, url):
    # /assets is a separate StaticFiles mount with its own containment check.
    # A 404 (not the SPA shell) shows the request reached that mount.
    resp = await spa_client.get(url)

    assert resp.status_code == 404
    assert SECRET not in resp.text


# ---------------------------------------------------------------------------
# SPA mounting
# ---------------------------------------------------------------------------


def test_mount_spa_without_a_bundle_mounts_nothing(tmp_path):
    spa = FastAPI()
    before = list(spa.routes)

    assert main_module.mount_spa(spa, tmp_path / "missing") is False

    assert list(spa.routes) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("url", ["/", "/sessions/abc", "/index.html"])
async def test_spa_serves_index_for_client_side_routes(spa_client, url):
    resp = await spa_client.get(url)

    assert resp.status_code == 200
    assert "text/html" in resp.headers["content-type"]
    assert resp.text == INDEX_HTML


@pytest.mark.asyncio
async def test_spa_serves_assets(spa_client):
    resp = await spa_client.get("/assets/app.js")

    assert resp.status_code == 200
    assert resp.text == ASSET_JS


@pytest.mark.asyncio
async def test_routes_registered_before_the_spa_win_over_it(static_dir):
    spa = FastAPI()

    @spa.get("/health")
    async def health():
        return {"status": "ok"}

    assert main_module.mount_spa(spa, static_dir) is True

    transport = ASGITransport(app=spa)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        resp = await ac.get("/health")

    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


# ---------------------------------------------------------------------------
# Internal resolve API
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@patch("app.config.settings.internal_api_token", INTERNAL_TOKEN)
async def test_resolve_requires_token(client):
    resp = await client.get("/internal/resolve/s_live")
    assert resp.status_code == 401


@pytest.mark.asyncio
@patch("app.config.settings.internal_api_token", INTERNAL_TOKEN)
async def test_resolve_rejects_wrong_token(client):
    resp = await client.get(
        "/internal/resolve/s_live", headers={"Authorization": "Bearer nope"}
    )
    assert resp.status_code == 403


@pytest.mark.asyncio
@patch("app.config.settings.internal_api_token", INTERNAL_TOKEN)
@patch("app.config.settings.api_keys", "key-a")
@patch("app.config.settings.admin_token", "admin-secret")
async def test_resolve_rejects_api_key_and_admin_token(client):
    for token in ("key-a", "admin-secret"):
        resp = await client.get(
            "/internal/resolve/s_live", headers={"Authorization": f"Bearer {token}"}
        )
        assert resp.status_code == 403


@pytest.mark.asyncio
@patch("app.config.settings.internal_api_token", "")
async def test_resolve_fails_closed_when_token_unset(client):
    for headers in ({}, {"Authorization": "Bearer anything"}):
        resp = await client.get("/internal/resolve/s_live", headers=headers)
        assert resp.status_code == 503


@pytest.mark.asyncio
@patch("app.config.settings.internal_api_token", INTERNAL_TOKEN)
async def test_resolve_live_session(client):
    resp = await client.get("/internal/resolve/s_live", headers=INTERNAL_AUTH)
    assert resp.status_code == 200
    assert resp.json() == {"machine_id": "m_live", "status": "live"}


@pytest.mark.asyncio
@patch("app.config.settings.internal_api_token", INTERNAL_TOKEN)
async def test_resolve_unknown_and_released_sessions(client):
    resp = await client.get("/internal/resolve/nope", headers=INTERNAL_AUTH)
    assert resp.status_code == 404
    assert resp.json()["detail"]["error"] == "session_not_found"

    resp = await client.get("/internal/resolve/s_released", headers=INTERNAL_AUTH)
    assert resp.status_code == 404
    assert resp.json()["detail"] == {
        "error": "session_not_active",
        "status": "released",
    }


@pytest.mark.asyncio
@patch("app.config.settings.internal_api_token", INTERNAL_TOKEN)
@pytest.mark.parametrize("session_id", ["s_stale", "s_unassigned"])
async def test_resolve_refuses_session_not_bound_to_its_machine(client, session_id):
    """A stale 'live' row must never route to a machine that moved on."""
    resp = await client.get(f"/internal/resolve/{session_id}", headers=INTERNAL_AUTH)
    assert resp.status_code == 404
    assert resp.json()["detail"]["error"] == "session_machine_unbound"


@pytest.mark.asyncio
@patch("app.config.settings.internal_api_token", INTERNAL_TOKEN)
async def test_resolve_refuses_a_live_session_past_its_expiry(client, seeded):
    """Expiry is final at expires_at: the proxy must not route to a session
    the TTL enforcer has not released yet. The refusal is final
    (session_not_active), not the retryable session_machine_unbound."""
    async with seeded() as db:
        session = await db.get(Session, "s_live")
        session.expires_at = datetime.utcnow() - timedelta(seconds=1)
        await db.commit()

    resp = await client.get("/internal/resolve/s_live", headers=INTERNAL_AUTH)

    assert resp.status_code == 404
    assert resp.json()["detail"] == {"error": "session_not_active", "status": "expired"}


@pytest.mark.asyncio
@patch("app.config.settings.internal_api_token", INTERNAL_TOKEN)
async def test_resolve_takes_no_lock_for_a_session_clearly_not_expired(
    client, monkeypatch
):
    """The normal path costs nothing extra: the lock is only for confirming
    an expiry."""
    from app.routers import internal

    lock = AsyncMock(side_effect=AssertionError("locked an unexpired session"))
    monkeypatch.setattr(internal, "lock_session_shared", lock)

    resp = await client.get("/internal/resolve/s_live", headers=INTERNAL_AUTH)

    assert resp.status_code == 200
    lock.assert_not_called()


@pytest.mark.asyncio
@patch("app.config.settings.internal_api_token", INTERNAL_TOKEN)
async def test_resolve_confirms_a_real_expiry_under_the_lock(client, seeded, monkeypatch):
    from app.routers import internal

    async with seeded() as db:
        session = await db.get(Session, "s_live")
        session.expires_at = datetime.utcnow() - timedelta(seconds=1)
        await db.commit()
    lock = AsyncMock(wraps=internal.lock_session_shared)
    monkeypatch.setattr(internal, "lock_session_shared", lock)

    resp = await client.get("/internal/resolve/s_live", headers=INTERNAL_AUTH)

    assert resp.status_code == 404
    assert resp.json()["detail"] == {"error": "session_not_active", "status": "expired"}
    lock.assert_awaited_once()


# ---------------------------------------------------------------------------
# Session ownership (public API)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@patch("app.config.settings.api_keys", "key-a,key-b")
async def test_owner_can_access_own_session(client):
    resp = await client.get("/sessions/s_live", headers=KEY_A)
    assert resp.status_code == 200
    assert resp.json()["id"] == "s_live"

    resp = await client.patch(
        "/sessions/s_live/extend", json={"extend_by": 300}, headers=KEY_A
    )
    assert resp.status_code == 200
    client.mock_pm.extend_session.assert_called_once()

    resp = await client.delete("/sessions/s_live", headers=KEY_A)
    assert resp.status_code == 200
    client.mock_pm.release_session.assert_called_once()


@pytest.mark.asyncio
@patch("app.config.settings.api_keys", "key-a,key-b")
async def test_other_key_cannot_read_session(client):
    resp = await client.get("/sessions/s_live", headers=KEY_B)
    assert resp.status_code == 404


@pytest.mark.asyncio
@patch("app.config.settings.api_keys", "key-a,key-b")
async def test_other_key_cannot_release_session(client):
    resp = await client.delete("/sessions/s_live", headers=KEY_B)
    assert resp.status_code == 404
    client.mock_pm.release_session.assert_not_called()


@pytest.mark.asyncio
@patch("app.config.settings.api_keys", "key-a,key-b")
async def test_other_key_cannot_extend_session(client):
    resp = await client.patch(
        "/sessions/s_live/extend", json={"extend_by": 300}, headers=KEY_B
    )
    assert resp.status_code == 404
    client.mock_pm.extend_session.assert_not_called()


@pytest.mark.asyncio
@patch("app.config.settings.api_keys", "key-a,key-b")
async def test_session_without_owner_is_not_accessible(client, seeded):
    async with seeded() as db:
        db.add(_session("s_ownerless", None, api_key=None))
        await db.commit()

    resp = await client.get("/sessions/s_ownerless", headers=KEY_A)
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# Session ID entropy
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_session_id_is_128_bit_hex(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc
):
    for i in range(2):
        await create_machine_record(
            db_session,
            machine_id=f"m_hot_{i}",
            fly_app="fleet-browsers",
            region="iad",
            size="shared-cpu-2x",
            image="test:latest",
            pool="hot",
        )
    await db_session.commit()
    pm = PoolManager(
        mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory=session_factory
    )

    first = await pm.create_session(ttl=600, api_key="key-a")
    second = await pm.create_session(ttl=600, api_key="key-a")

    # Lowercase hex only: the ID is used as a DNS label by the proxy.
    assert re.fullmatch(r"[0-9a-f]{32}", first["id"])
    assert re.fullmatch(r"[0-9a-f]{32}", second["id"])
    assert first["id"] != second["id"]


# ---------------------------------------------------------------------------
# Session routing must be configured in production
# ---------------------------------------------------------------------------
#
# Without BROWSER_PROXY_DOMAIN there is no per-session hostname: every session
# would be handed the same shared, unauthenticated URL of the browser app.


async def _pool_manager_with_hot_machine(
    db, machine_svc, session_svc, proxy_svc, session_factory
):
    await create_machine_record(
        db,
        machine_id="m_hot",
        fly_app="fleet-browsers",
        region="iad",
        size="shared-cpu-2x",
        image="test:latest",
        pool="hot",
    )
    await db.commit()
    return PoolManager(machine_svc, session_svc, proxy_svc, session_factory=session_factory)


@pytest.mark.asyncio
@patch("app.config.settings.browser_proxy_domain", "")
async def test_create_session_refused_on_fly_without_proxy_domain(
    monkeypatch, db_session, session_factory, mock_machine_svc, mock_session_svc,
    mock_proxy_svc,
):
    monkeypatch.setenv("FLY_APP_NAME", "fleet-control")
    pm = await _pool_manager_with_hot_machine(
        db_session, mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory
    )

    with pytest.raises(RuntimeError, match="BROWSER_PROXY_DOMAIN"):
        await pm.create_session(ttl=600, api_key="key-a")

    # Refused before touching the pool: nothing claimed, started or uncordoned.
    machine = await db_session.get(Machine, "m_hot")
    assert machine.pool == "hot"
    assert machine.session_id is None
    mock_machine_svc.start_machine.assert_not_called()
    mock_machine_svc.uncordon.assert_not_called()
    mock_machine_svc.set_metadata.assert_not_called()


@pytest.mark.asyncio
@patch("app.config.settings.browser_proxy_domain", "proxy.test")
async def test_create_session_allowed_on_fly_with_proxy_domain(
    monkeypatch, db_session, session_factory, mock_machine_svc, mock_session_svc,
    mock_proxy_svc,
):
    monkeypatch.setenv("FLY_APP_NAME", "fleet-control")
    pm = await _pool_manager_with_hot_machine(
        db_session, mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory
    )

    result = await pm.create_session(ttl=600, api_key="key-a")

    assert result["websocket_url"] == f"wss://{result['id']}.proxy.test"


@pytest.mark.asyncio
@patch("app.config.settings.browser_proxy_domain", "")
async def test_create_session_allowed_locally_without_proxy_domain(
    monkeypatch, db_session, session_factory, mock_machine_svc, mock_session_svc,
    mock_proxy_svc,
):
    monkeypatch.delenv("FLY_APP_NAME", raising=False)
    pm = await _pool_manager_with_hot_machine(
        db_session, mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory
    )

    result = await pm.create_session(ttl=600, api_key="key-a")

    assert result["status"] == "live"
    assert result["machine_id"] == "m_hot"


@pytest.mark.asyncio
@patch("app.config.settings.browser_proxy_domain", "")
@patch("app.config.settings.api_keys", "key-a")
@patch("app.config.settings.admin_token", "admin-secret")
@pytest.mark.parametrize(
    "path, token",
    [("/sessions", "key-a"), ("/api/ui/sessions/create", "admin-secret")],
)
async def test_session_endpoints_return_503_on_fly_without_proxy_domain(
    monkeypatch, client, seeded, mock_machine_svc, mock_session_svc, mock_proxy_svc,
    path, token,
):
    monkeypatch.setenv("FLY_APP_NAME", "fleet-control")
    async with seeded() as db:
        db.add(_machine("m_hot", "hot"))
        await db.commit()
    pm = PoolManager(mock_machine_svc, mock_session_svc, mock_proxy_svc)
    set_pool_manager(pm)
    set_services(mock_machine_svc, pm)

    resp = await client.post(
        path, json={"ttl": 600}, headers={"Authorization": f"Bearer {token}"}
    )

    assert resp.status_code == 503
    assert "BROWSER_PROXY_DOMAIN" in resp.json()["detail"]
    async with seeded() as db:
        assert (await db.get(Machine, "m_hot")).pool == "hot"
