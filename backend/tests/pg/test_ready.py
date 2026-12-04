"""``GET /ready`` against a real Postgres: the real query, the statement and
lock timeouts the server enforces, and the application deadline when the
server never answers (through a relay that withholds its replies).
"""

import asyncio
from datetime import datetime, timezone

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings
from app.db import engine as db_engine
from app.db import operations as ops
from app.db.engine import dispose_within, track_connections
from app.main import app
from app.routers import ready
from app.workers import leader
from tests.pg.test_leadership_fixup import Proxy

pytestmark = pytest.mark.postgres

ADMIN_TOKEN = "admin-token-for-ready-pg-tests"
ADMIN = {"Authorization": f"Bearer {ADMIN_TOKEN}"}
BASIC_READY = {"status": "ready"}

# A query that outlasts every bound, tagged so its backend can be found.
SLOW_QUERY = "SELECT pg_sleep(5) /* ready-probe-test */"


@pytest.fixture(autouse=True)
def admin_token(monkeypatch):
    monkeypatch.setattr(settings, "admin_token", ADMIN_TOKEN)


@pytest.fixture(autouse=True)
def fresh_checks():
    """No check in flight and no cached result from another test."""
    ready.reset()
    yield
    ready.reset()


def not_ready_body(resp, **extra) -> dict:
    """The 503 body: the probe's fields and the error format's, with the
    request ID the response's header carries."""
    return {
        "status": "not_ready",
        "reason": "database",
        "detail": ready.NOT_READY_DETAIL,
        "code": "not_ready",
        "request_id": resp.headers["x-request-id"],
        **extra,
    }


@pytest.fixture(autouse=True)
def no_lease(monkeypatch):
    if hasattr(app.state, "worker_lease"):
        monkeypatch.delattr(app.state, "worker_lease")


@pytest.fixture
def database(monkeypatch, pg_sessions):
    """The app's session factory is the test database's."""
    monkeypatch.setattr(db_engine, "async_session_factory", pg_sessions)
    return pg_sessions


@pytest_asyncio.fixture
async def client():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


@pytest_asyncio.fixture
async def relayed(monkeypatch, pg_url, pg_engine):
    """The app's session factory reaches the test database through a relay
    the test can freeze. Yields the relay."""
    assert pg_url.database.endswith("_test")
    proxy = Proxy(pg_url.host, pg_url.port)
    port = await proxy.start()
    engine = create_async_engine(pg_url.set(host="127.0.0.1", port=port), pool_size=2)
    track_connections(engine)
    monkeypatch.setattr(
        db_engine,
        "async_session_factory",
        async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False),
    )
    try:
        yield proxy
    finally:
        await proxy.close()
        await unwound()
        await dispose_within(engine)


async def unwound(limit: float = 10.0) -> None:
    """Let checks abandoned at the deadline finish unwinding."""
    loop = asyncio.get_running_loop()
    end = loop.time() + limit
    while ready._abandoned:
        assert loop.time() < end, "an abandoned check never unwound"
        await asyncio.sleep(0.05)


async def slow_queries_running(pg_sessions) -> int:
    async with pg_sessions() as db:
        return (
            await db.execute(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' "
                    "AND query LIKE '%ready-probe-test%' AND pid <> pg_backend_pid()"
                )
            )
        ).scalar_one()


async def timed(client, **kwargs):
    loop = asyncio.get_running_loop()
    began = loop.time()
    resp = await client.get("/ready", **kwargs)
    return resp, loop.time() - began


async def test_ready_on_a_real_database(database, client):
    resp, took = await timed(client)

    assert resp.status_code == 200
    assert resp.json() == BASIC_READY
    assert took < ready.READY_DEADLINE_SECONDS


async def test_the_server_cancels_a_query_past_the_statement_timeout(
    monkeypatch, database, client
):
    # A generous deadline: only the server's statement timeout (1s) can end
    # this query before it does.
    monkeypatch.setattr(ready, "READY_QUERY", SLOW_QUERY)
    monkeypatch.setattr(ready, "READY_DEADLINE_SECONDS", 4.0)

    resp, took = await timed(client)

    assert resp.status_code == 503
    assert resp.json() == not_ready_body(resp)
    assert "statement timeout" not in resp.text
    assert 0.9 <= took < 2.5
    assert await slow_queries_running(database) == 0


async def test_the_application_deadline_ends_a_check_first(monkeypatch, database, client):
    monkeypatch.setattr(ready, "READY_QUERY", SLOW_QUERY)
    monkeypatch.setattr(ready, "READY_DEADLINE_SECONDS", 0.3)

    resp, took = await timed(client)

    assert resp.status_code == 503
    assert resp.json() == not_ready_body(resp)
    assert 0.29 <= took < 1.0
    # The abandoned query does not run on: it is cancelled and its
    # connection given up, and the server stops it.
    await unwound()
    for _ in range(40):
        if await slow_queries_running(database) == 0:
            break
        await asyncio.sleep(0.05)
    assert await slow_queries_running(database) == 0
    # The pool is usable afterwards.
    monkeypatch.setattr(ready, "READY_QUERY", "SELECT 1")
    monkeypatch.setattr(ready, "READY_DEADLINE_SECONDS", 2.0)
    ready.reset()  # not the cached failure: a new check
    assert (await client.get("/ready")).status_code == 200


async def test_a_server_that_stops_answering_answers_503_at_the_deadline(
    monkeypatch, relayed, client
):
    monkeypatch.setattr(ready, "READY_DEADLINE_SECONDS", 0.5)
    assert (await client.get("/ready")).status_code == 200  # a pooled connection now exists

    relayed.freeze()
    ready.reset()  # not the cached success: a new check
    resp, took = await timed(client)

    assert resp.status_code == 503
    assert resp.json() == not_ready_body(resp)
    # Neither the statement timeout (the client never hears it) nor the
    # connection's close (which waits for the server) holds the answer.
    assert 0.49 <= took < 1.5


async def test_a_server_that_never_accepts_the_connection_answers_503(
    monkeypatch, relayed, client
):
    monkeypatch.setattr(ready, "READY_DEADLINE_SECONDS", 0.5)
    relayed.freeze()  # before any connection: the handshake never completes

    resp, took = await timed(client)

    assert resp.status_code == 503
    assert resp.json() == not_ready_body(resp)
    assert 0.49 <= took < 1.5


async def test_admin_sees_the_real_lease(monkeypatch, database, client):
    lease = leader.LeaderLease(database, holder="this-instance-0001")
    assert await lease.attempt() == leader.HELD
    monkeypatch.setattr(app.state, "worker_lease", lease, raising=False)

    resp = await client.get("/ready", headers=ADMIN)

    assert resp.status_code == 200
    body = resp.json()
    async with database() as db:
        holder, expires_at = await ops.read_lease(db, leader.LEASE_NAME)
    assert body["lease"]["holder"] == holder == "this-instance-0001"
    # Stored naive, in UTC by the database clock; answered with its offset.
    assert expires_at.tzinfo is None
    assert datetime.fromisoformat(body["lease"]["expires_at"]) == expires_at.replace(
        tzinfo=timezone.utc
    )
    assert body["lease"]["holder_is_this_instance"] is True
    assert body["leading"] is True
    assert set(body["seconds_since_last_cycle"]) == {
        "ttl_enforcer", "replenisher", "destroy_processor", "dead_watcher",
    }


async def test_a_lease_read_behind_a_lock_is_bounded_and_does_not_change_the_status(
    database, client
):
    # A migration-like lock on the lease table: the lease read waits for it
    # until the lock timeout (1s); SELECT 1 does not touch the table.
    async with database() as holder:
        await holder.execute(text("LOCK TABLE worker_leases IN ACCESS EXCLUSIVE MODE"))

        resp, took = await timed(client, headers=ADMIN)

        await holder.rollback()

    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ready"
    assert body["lease"] is None
    assert 0.9 <= took < ready.READY_DEADLINE_SECONDS + 0.5
    assert "lock" not in resp.text
