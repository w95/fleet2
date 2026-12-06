"""Pool stop and resume: one database transaction, no Fly calls.

That the changes are committed before the response, and the lock order, are
tested against real Postgres in tests/pg/.
"""

from datetime import datetime
from unittest.mock import MagicMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select, update

from app.config import settings
from app.db import states
from app.db.engine import get_db
from app.db.models import Machine, PoolConfig, Session
from app.main import app
from app.routers import ui
from tests.worker_support import (
    ago,
    commit,
    events,
    file_engine,
    machine,
    row,
    session,
    session_row,
    sessions_for,
    transitions,
)

ADMIN = {"Authorization": "Bearer admin-secret"}
QUEUED = ["assigned", "cold", "hot", "provisioning", "starting", "stopping"]
LEFT = ["destroy_queue", "destroying", "destroyed"]
# More live sessions than list_sessions returns by default.
EXTRA_SESSIONS = 120


@pytest_asyncio.fixture
async def factory(tmp_path):
    engine = await file_engine(tmp_path / "pool_stop.db")
    sessions = sessions_for(engine)
    await commit(sessions, PoolConfig(id=1, paused=False))
    yield sessions
    await engine.dispose()


@pytest.fixture
def machine_svc():
    # Any use of the Fly service at all raises.
    return MagicMock(spec=[])


@pytest_asyncio.fixture
async def client(factory, machine_svc, monkeypatch):
    async def override_get_db():
        async with factory() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    monkeypatch.setattr(settings, "admin_token", "admin-secret")
    monkeypatch.setattr(ui, "_machine_svc", machine_svc)
    app.dependency_overrides[get_db] = override_get_db
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as http:
        yield http
    app.dependency_overrides.clear()


@pytest_asyncio.fixture
async def seeded(factory):
    """One machine in every state, and live sessions with and without one."""
    machines = [
        machine(
            f"m_{pool}",
            pool,
            generation=2,
            state_changed_at=ago(500),
            session_id="s_assigned" if pool == "assigned" else None,
            hot_since=ago(300) if pool in ("hot", "assigned") else None,
        )
        for pool in sorted(states.ALL)
    ]
    sessions = [session("s_assigned", "m_assigned")]
    sessions += [session(f"s_{i:03}", None) for i in range(EXTRA_SESSIONS)]
    sessions += [
        session("s_pending", None, "pending"),
        session("s_released", "m_hot", "released"),
        session("s_expired", None, "expired"),
        session("s_lost", None, "lost"),
    ]
    await commit(factory, *machines, *sessions)


async def _stop(client):
    response = await client.post("/api/ui/pool/stop", headers=ADMIN)
    assert response.status_code == 200, response.text
    return response.json()


async def _paused(factory) -> bool:
    async with factory() as db:
        return await db.scalar(select(PoolConfig.paused).where(PoolConfig.id == 1))


async def test_response_counts_what_was_done(client, seeded, factory):
    body = await _stop(client)

    assert body == {
        "status": "paused",
        "sessions_ended": EXTRA_SESSIONS + 1,
        "machines_queued": len(QUEUED),
    }
    assert await _paused(factory) is True


async def test_every_live_session_is_ended_and_no_other(client, seeded, factory):
    columns = (Session.id, Session.status, Session.release_reason, Session.released_at)
    async with factory() as db:
        before = {r.id: r for r in await db.execute(select(*columns))}

    await _stop(client)

    async with factory() as db:
        after = {r.id: r for r in await db.execute(select(*columns))}
    live = {i for i, r in before.items() if r.status == "live"}
    assert len(live) == EXTRA_SESSIONS + 1
    for session_id, stored in after.items():
        if session_id in live:
            assert (stored.status, stored.release_reason) == ("released", "pool_stopped")
            assert abs((datetime.utcnow() - stored.released_at).total_seconds()) < 10
        else:
            assert stored == before[session_id]


@pytest.mark.parametrize("pool", QUEUED)
async def test_machines_not_on_the_destroy_path_are_queued(client, seeded, factory, pool):
    before = await row(factory, f"m_{pool}")

    await _stop(client)

    after = await row(factory, f"m_{pool}")
    assert (after.pool, after.generation, after.session_id) == ("destroy_queue", 3, None)
    assert after.state_changed_at > before.state_changed_at
    assert await transitions(factory, f"m_{pool}") == [
        (pool, "destroy_queue", "pool_stopped")
    ]
    # Nothing is destroyed yet, and running time stays open.
    assert after.destroyed_at is None
    assert after.cost_cents is None
    assert after.hot_since == before.hot_since
    assert after.total_hot_seconds == before.total_hot_seconds


@pytest.mark.parametrize("pool", LEFT)
async def test_the_destroy_path_keeps_its_place(client, seeded, factory, pool):
    before = await row(factory, f"m_{pool}")

    await _stop(client)

    assert await row(factory, f"m_{pool}") == before
    assert await transitions(factory, f"m_{pool}") == []


async def test_records_the_event_and_calls_no_fly(client, seeded, factory, monkeypatch):
    svc = MagicMock()
    monkeypatch.setattr(ui, "_machine_svc", svc)

    await _stop(client)

    assert svc.method_calls == []
    assert await events(factory) == [("pool_stopped", None, None)]


async def test_works_with_no_machine_service(client, seeded, factory, monkeypatch):
    monkeypatch.setattr(ui, "_machine_svc", None)

    body = await _stop(client)

    assert body["machines_queued"] == len(QUEUED)
    assert (await session_row(factory, "s_assigned")).status == "released"


@pytest.mark.parametrize(
    "moved_to, queued", [("assigned", True), ("destroying", False)]
)
async def test_a_machine_that_moved_after_the_read(
    client, factory, monkeypatch, moved_to, queued
):
    """Still in a state pool stop queues: queued whatever its generation now
    is. Already on the destroy path: left, and not counted."""
    await commit(factory, machine("m1", "hot"))
    real = ui.transition_machine

    async def move_first(db, machine_id, *args, **kwargs):
        await db.execute(update(Machine).values(pool=moved_to, generation=5))
        return await real(db, machine_id, *args, **kwargs)

    monkeypatch.setattr(ui, "transition_machine", move_first)

    body = await _stop(client)

    assert body["machines_queued"] == (1 if queued else 0)
    after = await row(factory, "m1")
    assert (after.pool, after.generation) == (
        ("destroy_queue", 6) if queued else ("destroying", 5)
    )


async def test_stop_then_start(client, factory):
    await _stop(client)
    assert await _paused(factory) is True

    response = await client.post("/api/ui/pool/start", headers=ADMIN)

    assert response.status_code == 200
    assert response.json() == {"status": "resumed"}
    assert await _paused(factory) is False


async def test_an_error_that_is_not_a_lock_timeout_is_not_a_503(
    client, factory, monkeypatch
):
    async def broken(*args):
        raise RuntimeError("boom")

    monkeypatch.setattr(ui, "end_live_sessions", broken)

    response = await client.post("/api/ui/pool/stop", headers=ADMIN)

    # Not reported as a lock wait: an internal error, its text not sent.
    assert response.status_code == 500
    assert response.json()["code"] == "internal_error"
    assert "boom" not in response.text
