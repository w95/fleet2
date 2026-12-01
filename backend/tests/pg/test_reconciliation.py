"""The dead watcher, destroy processor and pool stop against real Postgres:
claims under concurrency, nothing checked out during a Fly call, and commits
that do not depend on request cleanup."""

import asyncio
import functools
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select, text, update

from app.config import settings
from app.db import operations as ops
from app.db import states
from app.db.engine import get_db
from app.db.models import Machine, PoolConfig, Session
from app.main import app
from app.routers import ui
from app.services.machine_service import MachineService
from app.workers import dead_watcher, phases
from app.workers.dead_watcher import run_once
from app.workers.destroy_processor import process_one
from tests.pg.helpers import (
    DEFAULT_TIMEOUT,
    Gate,
    backend_pid,
    gated,
    make_machine,
    wait_until_blocked,
)
from tests.worker_support import ago, cost_cents, fly, fly_service

ADMIN = {"Authorization": "Bearer admin-secret"}


async def _machines(pg_sessions) -> dict[str, Machine]:
    async with pg_sessions() as db:
        return {m.id: m for m in await db.scalars(select(Machine))}


async def _machine(pg_sessions, machine_id: str) -> Machine:
    return (await _machines(pg_sessions))[machine_id]


# ---------------------------------------------------------------------------
# Claim before act
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("returns_to_cold", [False, True], ids=["claimed", "came-back"])
async def test_a_machine_claimed_after_the_snapshot_is_not_stopped(
    pg_seed, pg_sessions, returns_to_cold
):
    """came-back: cold again by the time the watcher claims, so only the
    generation tells."""
    await pg_seed(make_machine("m1", pool="cold"))
    gate = Gate()

    async def list_machines():
        return [fly("m1", "started")]

    svc = fly_service()
    # Runs after the snapshot and before any repair.
    svc.list_machines = gated(list_machines, before=gate)

    watcher = asyncio.create_task(run_once(svc, pg_sessions))
    try:
        await gate.reached()
        async with pg_sessions() as db:
            claim = await ops.claim_cold_machine(db)
            assert claim.machine.id == "m1"
            if returns_to_cold:
                await ops.transition_machine(db, "m1", states.COLD, {states.STARTING})
            await db.commit()
        gate.open()
        await asyncio.wait_for(watcher, DEFAULT_TIMEOUT)
    finally:
        watcher.cancel()

    svc.stop_machine.assert_not_called()
    stored = await _machine(pg_sessions, "m1")
    assert (stored.pool, stored.generation) == (
        ("cold", 2) if returns_to_cold else ("starting", 1)
    )


# ---------------------------------------------------------------------------
# The destroy queue
# ---------------------------------------------------------------------------


async def test_a_machine_that_cannot_be_deleted_does_not_block_the_queue(
    pg_seed, pg_sessions
):
    others = ["m_a", "m_b", "m_c"]
    await pg_seed(
        make_machine("m_stuck", pool="destroy_queue", state_changed_at=ago(500)),
        *(
            make_machine(m, pool="destroy_queue", state_changed_at=ago(400 - i))
            for i, m in enumerate(others)
        ),
    )
    deleted = []

    async def destroy(machine_id):
        if machine_id == "m_stuck":
            raise RuntimeError("Fly API 500")
        deleted.append(machine_id)

    svc = fly_service([fly(m, "stopped") for m in ["m_stuck", "m_b", "m_c"]])
    svc.destroy_machine = AsyncMock(side_effect=destroy)

    assert await process_one(svc, pg_sessions) == "m_stuck"
    assert await process_one(svc, pg_sessions) == "m_a"
    assert (await _machine(pg_sessions, "m_stuck")).pool == "destroying"

    async with pg_sessions() as db:
        await db.execute(
            update(Machine)
            .where(Machine.id == "m_stuck")
            .values(state_changed_at=ago(100))
        )
        await db.commit()
    await run_once(svc, pg_sessions)
    assert (await _machine(pg_sessions, "m_stuck")).pool == "destroy_queue"

    # Requeued behind the machines that were already waiting.
    popped = [await process_one(svc, pg_sessions) for _ in range(4)]

    assert popped == ["m_b", "m_c", "m_stuck", None]
    assert deleted == others
    stored = await _machines(pg_sessions)
    assert {m: stored[m].pool for m in others} == dict.fromkeys(others, "destroyed")
    assert stored["m_stuck"].pool == "destroying"


async def test_a_delete_answering_404_finalises_with_the_cost(pg_seed, pg_sessions):
    await pg_seed(
        make_machine("m1", pool="destroy_queue", hot_since=ago(600.5))
    )
    requests = []

    def not_found(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(404, json={"error": "machine not found"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(not_found)) as client:
        await process_one(MachineService(http_client=client), pg_sessions)

    [request] = requests
    assert request.method == "DELETE"
    assert request.url.path.endswith("/machines/m1")
    stored = await _machine(pg_sessions, "m1")
    assert stored.pool == "destroyed"
    assert 600 <= stored.total_hot_seconds <= 605
    assert stored.cost_cents == cost_cents(stored.total_hot_seconds)
    assert stored.cost_cents > 0


# ---------------------------------------------------------------------------
# No connection is checked out during a Fly call
# ---------------------------------------------------------------------------


async def test_the_connection_count_sees_an_open_session(pg_engine, pg_sessions):
    """The measure the tests below rely on."""
    async with pg_sessions() as db:
        await db.execute(text("SELECT 1"))
        assert pg_engine.pool.checkedout() == 1
    assert pg_engine.pool.checkedout() == 0


def _counting(pg_engine, calls: list, name: str, result=None):
    async def call(*args):
        calls.append((name, args, pg_engine.pool.checkedout()))
        return result

    return AsyncMock(side_effect=call)


async def test_the_watcher_holds_no_connection_during_fly_calls(
    pg_engine, pg_seed, pg_sessions, monkeypatch
):
    await pg_seed(
        make_machine("m_cold", pool="cold"),
        make_machine("m_stopping", pool="stopping", state_changed_at=ago(100)),
    )
    calls: list = []
    monkeypatch.setattr(
        dead_watcher, "run_bounded", functools.partial(phases.run_bounded, limit=1)
    )
    svc = fly_service()
    listed = [fly(m, "started") for m in ("m_cold", "m_stopping", "m_orphan")]
    svc.list_machines = _counting(pg_engine, calls, "list", listed)

    async def find(machine_id):
        calls.append(("find", (machine_id,), pg_engine.pool.checkedout()))
        return next(m for m in listed if m["id"] == machine_id)

    svc.find_machine = AsyncMock(side_effect=find)
    svc.stop_machine = _counting(pg_engine, calls, "stop")
    svc.destroy_machine = _counting(pg_engine, calls, "destroy")

    await run_once(svc, pg_sessions)

    # The orphan is queued, not deleted, by the watcher.
    assert sorted(calls) == [
        ("find", ("m_cold",), 0),
        ("find", ("m_orphan",), 0),
        ("find", ("m_stopping",), 0),
        ("list", (), 0),
        ("stop", ("m_cold",), 0),
        ("stop", ("m_stopping",), 0),
    ]


async def test_the_destroy_processor_holds_no_connection_during_the_delete(
    pg_engine, pg_seed, pg_sessions
):
    await pg_seed(make_machine("m1", pool="destroy_queue"))
    calls: list = []
    svc = fly_service()
    svc.destroy_machine = _counting(pg_engine, calls, "destroy")

    await process_one(svc, pg_sessions)

    assert calls == [("destroy", ("m1",), 0)]


# ---------------------------------------------------------------------------
# Pool stop and start
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def rolling_back_client(pg_sessions, monkeypatch):
    """The pool routes with a request cleanup that rolls back: only what the
    route committed itself survives. Records each request's backend pid."""
    pids: list[int] = []

    async def override_get_db():
        async with pg_sessions() as db:
            pids.append(await backend_pid(db))
            try:
                yield db
            finally:
                await db.rollback()

    monkeypatch.setattr(settings, "admin_token", "admin-secret")
    # Any use of the Fly service at all raises.
    monkeypatch.setattr(ui, "_machine_svc", MagicMock(spec=[]))
    app.dependency_overrides[get_db] = override_get_db
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as http:
        http.pids = pids
        yield http
    app.dependency_overrides.clear()


async def _seed_assigned(pg_seed) -> None:
    now = datetime.utcnow()
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1", hot_since=now),
        Session(
            id="s1",
            machine_id="m1",
            status="live",
            ttl=600,
            started_at=now,
            expires_at=now + timedelta(seconds=600),
        ),
    )


async def _paused(pg_sessions) -> bool:
    async with pg_sessions() as db:
        return await db.scalar(select(PoolConfig.paused).where(PoolConfig.id == 1))


async def _set_paused(pg_sessions, paused: bool) -> None:
    async with pg_sessions() as db:
        await db.execute(update(PoolConfig).values(paused=paused))
        await db.commit()


async def test_pool_stop_commits_before_it_responds(
    pg_seed, pg_sessions, rolling_back_client
):
    await _seed_assigned(pg_seed)

    response = await rolling_back_client.post("/api/ui/pool/stop", headers=ADMIN)

    assert response.status_code == 200, response.text
    assert response.json() == {
        "status": "paused",
        "sessions_ended": 1,
        "machines_queued": 1,
    }
    assert await _paused(pg_sessions) is True
    async with pg_sessions() as db:
        session = await db.get(Session, "s1")
    assert (session.status, session.release_reason) == ("released", "pool_stopped")
    stored = await _machine(pg_sessions, "m1")
    assert (stored.pool, stored.session_id) == ("destroy_queue", None)


async def test_pool_start_commits_before_it_responds(pg_sessions, rolling_back_client):
    await _set_paused(pg_sessions, True)

    response = await rolling_back_client.post("/api/ui/pool/start", headers=ADMIN)

    assert response.status_code == 200, response.text
    assert await _paused(pg_sessions) is False


@pytest.mark.parametrize("already_paused", [False, True])
async def test_pool_stop_locks_the_configuration_before_anything_else(
    pg_seed, pg_sessions, rolling_back_client, already_paused
):
    """An allocation holds the row shared (ticket 05). Pool stop must wait for
    it before it locks a session or a machine. When the pool is already paused
    there is no update to wait on, only the explicit lock."""
    await _seed_assigned(pg_seed)
    await _set_paused(pg_sessions, already_paused)
    stop = None

    async with pg_sessions() as allocation:
        holder_pid = await backend_pid(allocation)
        await allocation.execute(
            select(PoolConfig.id).where(PoolConfig.id == 1).with_for_update(read=True)
        )
        stop = asyncio.create_task(
            rolling_back_client.post("/api/ui/pool/stop", headers=ADMIN)
        )
        try:
            await wait_until_blocked(
                pg_sessions, stop, rolling_back_client.pids, holder_pid
            )
            # Raises if pool stop already holds either row.
            for model in (Session, Machine):
                await allocation.execute(
                    select(model.id).with_for_update(nowait=True)
                )
            await allocation.commit()
            response = await asyncio.wait_for(stop, DEFAULT_TIMEOUT)
        finally:
            stop.cancel()

    assert response.status_code == 200, response.text
    assert (await _machine(pg_sessions, "m1")).pool == "destroy_queue"


async def test_pool_stop_ends_every_session_before_it_locks_a_machine(
    pg_seed, pg_sessions, rolling_back_client, monkeypatch, caplog
):
    """The watcher holds the session and has not reached the machine. Pool
    stop must wait on the session holding no machine lock, or the two
    deadlock."""
    await _seed_assigned(pg_seed)
    gate = Gate()
    watcher_pids: list[int] = []

    @asynccontextmanager
    async def recording_factory():
        async with pg_sessions() as db:
            watcher_pids.append(await backend_pid(db))
            yield db

    monkeypatch.setattr(
        dead_watcher, "lock_session", gated(ops.lock_session, after=gate)
    )
    caplog.set_level(logging.ERROR)
    # m1 is not listed on Fly.
    watcher = asyncio.create_task(run_once(fly_service([]), recording_factory))
    stop = None
    try:
        await gate.reached()
        stop = asyncio.create_task(
            rolling_back_client.post("/api/ui/pool/stop", headers=ADMIN)
        )
        await wait_until_blocked(
            pg_sessions, stop, rolling_back_client.pids, watcher_pids[-1]
        )
        async with pg_sessions() as probe:
            # Raises if pool stop already holds the machine.
            await probe.execute(
                select(Machine.id)
                .where(Machine.id == "m1")
                .with_for_update(nowait=True)
            )
            await probe.rollback()
        gate.open()
        _, response = await asyncio.wait_for(
            asyncio.gather(watcher, stop), DEFAULT_TIMEOUT
        )
    finally:
        watcher.cancel()
        if stop is not None:
            stop.cancel()

    # The watcher logs and swallows its errors, a deadlock among them.
    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == []
    assert response.status_code == 200, response.text
    assert response.json() == {
        "status": "paused",
        "sessions_ended": 0,
        "machines_queued": 0,
    }
    async with pg_sessions() as db:
        session = await db.get(Session, "s1")
    assert (session.status, session.release_reason) == ("lost", "machine_disappeared")
    assert (await _machine(pg_sessions, "m1")).pool == "destroyed"
