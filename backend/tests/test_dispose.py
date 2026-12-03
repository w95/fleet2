"""Disposing of an engine is bounded (``app.db.engine.dispose_within``), unit
tier: engine doubles. Against a real connection that never sees the server
close it, in tests/pg/test_dispose_bound.py.
"""

import asyncio
import logging
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from app import main
from app.db import engine as db_engine
from app.db.engine import dispose_within, track_connections
from app.workers.leader import LeaderLease
from tests.leader_support import FakeClock
from tests.worker_support import file_engine, sessions_for

SLACK = 0.3


class Driver:
    def __init__(self, on_terminate=None) -> None:
        self.terminated = 0
        self.on_terminate = on_terminate

    def terminate(self) -> None:
        self.terminated += 1
        if self.on_terminate is not None:
            self.on_terminate()


class SyncEngine:
    dialect = SimpleNamespace(get_driver_connection=lambda dbapi: dbapi)


class Record:
    """A pool record: ``dbapi_connection`` is None once closed."""

    def __init__(self, dbapi_connection) -> None:
        self.dbapi_connection = dbapi_connection


class FakeEngine:
    """An engine with one tracked connection. ``dispose`` returns once
    ``done`` is set: never, unless the test or the connection's terminate
    sets it."""

    def __init__(self, *, terminable=False) -> None:
        self.done = asyncio.Event()
        self.driver = Driver(self.done.set if terminable else None)
        self.sync_engine = SyncEngine()
        db_engine._records[self.sync_engine] = {
            Record(self.driver),
            Record(None),  # already closed
        }
        self.disposals = 0

    async def dispose(self) -> None:
        self.disposals += 1
        await self.done.wait()

    def __repr__(self) -> str:
        return "<the stuck engine>"


async def timed(awaitable, limit: float = 3.0):
    """(result, seconds). Fails, rather than hangs, past ``limit``."""
    loop = asyncio.get_running_loop()
    started = loop.time()
    task = asyncio.ensure_future(awaitable)
    done, _ = await asyncio.wait({task}, timeout=limit)
    if not done:
        task.cancel()
    assert done, f"still running after {limit}s"
    return task.result(), loop.time() - started


def warnings(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]


async def test_a_dispose_that_never_returns_is_abandoned_within_the_bound(caplog):
    engine = FakeEngine()

    result, took = await timed(dispose_within(engine, 0.2, 0.2))

    assert result is False
    assert 0.4 - 0.02 <= took < 0.4 + SLACK
    assert engine.driver.terminated == 1
    first, last = warnings(caplog)
    assert "<the stuck engine>" in first and "terminated 1 connection" in first
    assert "<the stuck engine>" in last and "abandoned" in last


async def test_connections_are_terminated_once_the_bound_passes(caplog):
    engine = FakeEngine(terminable=True)
    task = asyncio.create_task(dispose_within(engine, 0.3, 2))

    await asyncio.sleep(0.15)
    # Not before the bound.
    assert engine.driver.terminated == 0
    result, took = await timed(task)

    assert result is True
    assert took < 0.15 + SLACK
    assert engine.driver.terminated == 1
    assert len(warnings(caplog)) == 1 and "<the stuck engine>" in warnings(caplog)[0]


async def test_a_dispose_that_completes_in_time_terminates_nothing(caplog):
    engine = FakeEngine()
    asyncio.get_running_loop().call_later(0.05, engine.done.set)

    result, took = await timed(dispose_within(engine, 1, 1))

    assert result is True and took < 0.05 + SLACK
    assert engine.disposals == 1 and engine.driver.terminated == 0
    assert warnings(caplog) == []


async def test_a_dispose_that_raises_is_logged_not_raised(caplog):
    class Broken(FakeEngine):
        async def dispose(self):
            raise RuntimeError("pool broke")

    assert await dispose_within(Broken(), 1, 1) is True
    assert "pool broke" in warnings(caplog)[0]


async def test_the_bounds_default_to_the_module_constants_at_call_time(monkeypatch):
    assert (db_engine.DISPOSE_SECONDS, db_engine.DISPOSE_GRACE_SECONDS) == (5.0, 1.0)
    monkeypatch.setattr(db_engine, "DISPOSE_SECONDS", 0.1)
    monkeypatch.setattr(db_engine, "DISPOSE_GRACE_SECONDS", 0.1)

    result, took = await timed(dispose_within(FakeEngine()))

    assert result is False and took < 0.2 + SLACK


def test_the_applications_engine_is_tracked():
    assert db_engine.engine.sync_engine in db_engine._records


async def test_tracking_records_open_connections_and_drops_closed_ones(tmp_path):
    engine = await file_engine(tmp_path / "tracked.db")
    await engine.dispose()
    track_connections(engine)
    records = db_engine._records[engine.sync_engine]
    sessions = sessions_for(engine)
    try:
        for _ in range(3):
            async with sessions() as db:
                await db.execute(text("SELECT 1"))
                assert len([r for r in records if r.dbapi_connection is not None]) == 1
            await engine.dispose()
        # Records of closed connections do not pile up (they may already
        # be gone: the registry holds them weakly).
        assert len(records) <= 1
    finally:
        await engine.dispose()


async def test_a_tracked_engine_is_freed_once_disposed_and_dropped(tmp_path):
    """The registry must not keep an engine alive: a record holds its pool
    and the pool holds the engine, so strong references from the registry
    would retain every engine ever tracked, with its pool and records."""
    import gc
    import weakref

    engine = await file_engine(tmp_path / "freed.db")
    # file_engine opened a connection before tracking; start from an empty
    # pool so the connection below goes through the tracked "connect" event.
    await engine.dispose()
    track_connections(engine)
    async with sessions_for(engine)() as db:
        await db.execute(text("SELECT 1"))
    assert len(db_engine._records[engine.sync_engine]) == 1  # it was tracked
    assert await dispose_within(engine) is True

    sync_ref = weakref.ref(engine.sync_engine)
    pool_ref = weakref.ref(engine.sync_engine.pool)
    del engine, db
    for _ in range(3):
        gc.collect()

    assert sync_ref() is None
    assert pool_ref() is None


async def test_the_lifespan_shutdown_is_bounded_when_dispose_never_returns(
    tmp_path, monkeypatch, caplog
):
    monkeypatch.setattr(db_engine, "DISPOSE_SECONDS", 0.2)
    monkeypatch.setattr(db_engine, "DISPOSE_GRACE_SECONDS", 0.1)
    database = await file_engine(tmp_path / "lifespan.db")
    lease = LeaderLease(sessions_for(database), holder="a", clock=FakeClock())
    order: list[str] = []
    real_stop = lease.stop

    async def stop():
        outcome = await real_stop()
        order.append(f"lease stopped: {outcome}")
        return outcome

    lease.stop = stop

    class Stuck(FakeEngine):
        async def dispose(self):
            order.append("dispose started")
            await super().dispose()

    async def idle(*args, leadership):
        await asyncio.Event().wait()

    for name in (
        "ttl_enforcer_loop", "replenisher_loop",
        "destroy_processor_loop", "dead_watcher_loop",
    ):
        monkeypatch.setattr(main, name, idle)
    monkeypatch.setattr(main, "LeaderLease", lambda: lease)
    monkeypatch.setattr(main, "engine", Stuck())
    monkeypatch.setattr(main.sessions, "set_pool_manager", lambda pm: None)
    monkeypatch.setattr(main.ui, "set_services", lambda *a: None)

    async def run():
        async with main.lifespan(SimpleNamespace(state=SimpleNamespace())):
            await asyncio.sleep(0.01)

    try:
        _, took = await timed(run())
    finally:
        await database.dispose()

    assert took < 0.3 + SLACK + 0.2
    assert order == ["lease stopped: released", "dispose started"]
    assert any("abandoned" in message for message in warnings(caplog))
