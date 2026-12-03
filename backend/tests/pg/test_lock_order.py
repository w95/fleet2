"""Lock order (session, then machine) against pool stop, on real Postgres.

Pool stop ends every live session and only then locks machines. Anything that
locks a session and its machine the other way round deadlocks with it.
"""

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select

from app.config import settings
from app.db.engine import get_db
from app.db.models import Machine, MachineStateTransition, PoolEvent, Session
from app.db.operations import end_live_sessions
from app.main import app
from app.routers import ui
from app.services.pool_manager import PoolManager
from app.workers import dead_watcher
from tests.pg.helpers import (
    DEFAULT_TIMEOUT,
    Gate,
    backend_pid,
    gated,
    make_machine,
    wait_until_blocked,
)
from tests.leader_support import AlwaysLeads

ADMIN = {"Authorization": "Bearer admin-secret"}


class _BreakLoop(BaseException):
    """Ends the watcher after one pass; its own handlers do not catch it."""


@pytest_asyncio.fixture
async def assigned(pg_seed):
    """One assigned machine serving a live session."""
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


@pytest_asyncio.fixture
async def pool_stop(pg_sessions, monkeypatch):
    """POST /api/ui/pool/stop on its own connection, held after it has ended
    the sessions and before it touches the machines.

    ``await pool_stop.start()`` returns the running request once it is held.
    """
    gate = Gate()
    pids: list[int] = []

    async def override_get_db():
        async with pg_sessions() as db:
            pids.append(await backend_pid(db))
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    # Pool stop makes no Fly calls: any call on this mock fails the test.
    svc = MagicMock(spec=[])
    monkeypatch.setattr(settings, "admin_token", "admin-secret")
    monkeypatch.setattr(ui, "_machine_svc", svc)
    monkeypatch.setattr(
        ui, "end_live_sessions", gated(end_live_sessions, after=gate)
    )
    app.dependency_overrides[get_db] = override_get_db
    tasks: list[asyncio.Task] = []

    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as http:

        async def start() -> asyncio.Task:
            tasks.append(
                asyncio.create_task(http.post("/api/ui/pool/stop", headers=ADMIN))
            )
            await gate.reached()
            return tasks[0]

        yield SimpleNamespace(start=start, gate=gate, pids=pids)

        gate.open()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    app.dependency_overrides.clear()


def _recording_factory(pg_sessions, pids: list[int]):
    @asynccontextmanager
    async def factory():
        async with pg_sessions() as db:
            pids.append(await backend_pid(db))
            yield db

    return factory


async def _stored(pg_sessions):
    async with pg_sessions() as db:
        machine = await db.get(Machine, "m1")
        session = await db.get(Session, "s1")
        events = set((await db.execute(select(PoolEvent.event_type))).scalars())
        reasons = list(
            (
                await db.execute(
                    select(MachineStateTransition.reason).order_by(
                        MachineStateTransition.id
                    )
                )
            ).scalars()
        )
    return machine, session, events, reasons


@pytest.mark.parametrize("fly_state", ["missing", "stopped"])
async def test_dead_watcher_and_pool_stop_do_not_deadlock(
    assigned, pool_stop, pg_sessions, monkeypatch, caplog, fly_state
):
    watcher_pids: list[int] = []
    results = []

    def spy(fn):
        async def wrapper(*args, **kwargs):
            result = await fn(*args, **kwargs)
            results.append(result)
            return result

        return wrapper

    async def end_loop(_seconds):
        raise _BreakLoop

    # Only the watcher's own view of asyncio: the test still needs to sleep.
    monkeypatch.setattr(dead_watcher, "asyncio", SimpleNamespace(sleep=end_loop))
    for name in ("transition_machine", "finalize_destroyed"):
        monkeypatch.setattr(dead_watcher, name, spy(getattr(dead_watcher, name)))

    svc = MagicMock()
    svc.list_machines = AsyncMock(
        return_value=[] if fly_state == "missing" else [{"id": "m1", "state": "stopped"}]
    )
    svc.find_machine = AsyncMock(
        return_value=None if fly_state == "missing" else {"id": "m1", "state": "stopped"}
    )

    async def watch() -> None:
        with pytest.raises(_BreakLoop):
            await dead_watcher.dead_watcher_loop(
                svc, _recording_factory(pg_sessions, watcher_pids), leadership=AlwaysLeads()
            )

    caplog.set_level(logging.ERROR)
    stop = await pool_stop.start()
    watcher = asyncio.create_task(watch())
    try:
        # The watcher has read the pool as it was before the stop and is now
        # waiting for something pool stop holds.
        await wait_until_blocked(
            pg_sessions, watcher, watcher_pids, pool_stop.pids[-1]
        )
        pool_stop.gate.open()
        response, _ = await asyncio.wait_for(
            asyncio.gather(stop, watcher), DEFAULT_TIMEOUT
        )
    finally:
        watcher.cancel()

    # The watcher logs and swallows its errors, a deadlock among them.
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert errors == []
    assert response.status_code == 200
    # Its guard failed against what pool stop committed.
    assert [r.applied for r in results] == [False]

    machine, session, events, reasons = await _stored(pg_sessions)
    assert (session.status, session.release_reason) == ("released", "pool_stopped")
    # Queued for the destroy processor, not destroyed by the request.
    assert (machine.pool, machine.session_id) == ("destroy_queue", None)
    assert reasons == ["pool_stopped"]
    assert events.isdisjoint(
        {"session_lost", "machine_lost", "machine_unexpected_state"}
    )


async def test_session_release_and_pool_stop_do_not_deadlock(
    assigned, pool_stop, pg_sessions
):
    # Every Fly call fails the test: pool stop wins, so the release finds its
    # session already ended and sends nothing.
    machine_svc = MagicMock(spec=[])
    release_pids: list[int] = []
    manager = PoolManager(
        machine_svc,
        MagicMock(),
        MagicMock(),
        session_factory=_recording_factory(pg_sessions, release_pids),
    )

    async def release() -> None:
        # Phases 1 to 3 each open their own transaction; the first one waits
        # for the session lock pool stop holds.
        result = await manager.release_session("s1")
        assert result.outcome == "already_ended"

    stop = await pool_stop.start()
    releasing = asyncio.create_task(release())
    try:
        await wait_until_blocked(
            pg_sessions, releasing, release_pids, pool_stop.pids[-1]
        )
        pool_stop.gate.open()
        # A deadlock surfaces as an error from one of the two.
        response, _ = await asyncio.wait_for(
            asyncio.gather(stop, releasing), DEFAULT_TIMEOUT
        )
    finally:
        releasing.cancel()

    assert response.status_code == 200
    machine, session, _, reasons = await _stored(pg_sessions)
    assert session.status == "released"
    assert (machine.pool, machine.session_id) == ("destroy_queue", None)
    assert reasons == ["pool_stopped"]
