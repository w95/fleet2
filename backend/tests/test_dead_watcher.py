"""Stress tests for dead_watcher reconciliation.

Each test simulates a specific DB vs Fly state mismatch and verifies
the dead_watcher resolves it correctly in a single pass.
"""

import pytest
import pytest_asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.db.models import Base, Machine, Session
from app.db.operations import (
    get_machine,
    get_session,
    list_machines,
    update_machine_pool,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest_asyncio.fixture
async def db_engine():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield engine
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest_asyncio.fixture
async def db_session(db_engine):
    factory = async_sessionmaker(
        db_engine, class_=AsyncSession, expire_on_commit=False
    )
    async with factory() as session:
        yield session
        await session.rollback()


@pytest_asyncio.fixture
async def session_factory(db_engine):
    """Return the factory itself for patching async_session_factory."""
    return async_sessionmaker(
        db_engine, class_=AsyncSession, expire_on_commit=False
    )


def _machine(mid: str, pool: str, **kw) -> Machine:
    """Shorthand for creating a Machine with minimal required fields."""
    return Machine(
        id=mid,
        pool=pool,
        fly_app="fleet-browsers",
        region="iad",
        size="shared-cpu-2x",
        image="test:latest",
        ip="fdaa::1",
        **kw,
    )


def _fly(mid: str, state: str, name: str = "browser-abc", **kw) -> dict:
    """Shorthand for a Fly Machines API response entry."""
    created = kw.pop("created_at", (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat())
    return {"id": mid, "state": state, "name": name, "created_at": created, **kw}


class _BreakLoop(BaseException):
    """Custom exception to break out of infinite worker loops in tests.

    Inherits from BaseException (not Exception) so it is NOT caught by
    ``except Exception`` guards inside the worker loops.
    """
    pass


async def _run_dead_watcher_once(session_factory, machine_svc):
    """Run exactly one iteration of the dead_watcher reconciliation logic.

    We import the inner loop body and patch async_session_factory so it
    uses our in-memory test DB.
    """
    from app.workers.dead_watcher import dead_watcher_loop

    # Patch to run one iteration then break
    with patch("app.workers.dead_watcher.async_session_factory", session_factory):
        with patch("app.workers.dead_watcher.asyncio.sleep", side_effect=_BreakLoop):
            try:
                await dead_watcher_loop(machine_svc)
            except _BreakLoop:
                pass  # expected — breaks the while-True loop after one pass


# ---------------------------------------------------------------------------
# 1. Machine missing from Fly → mark destroyed
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_machine_missing_from_fly_marked_destroyed(db_session, session_factory):
    """A machine in DB (hot) but not returned by Fly list → mark destroyed."""
    db_session.add(_machine("m1", "hot"))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[])  # Fly has nothing

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "destroyed"
    assert m.destroyed_at is not None


# ---------------------------------------------------------------------------
# 2. Machine missing from Fly with live session → session lost + destroyed
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_machine_missing_with_session_marks_lost(db_session, session_factory):
    """Assigned machine vanishes from Fly → session marked lost, machine destroyed."""
    db_session.add(_machine("m1", "assigned", session_id="sess_1"))
    db_session.add(Session(
        id="sess_1", machine_id="m1", status="live", ttl=600,
        started_at=datetime.utcnow(),
        expires_at=datetime.utcnow() + timedelta(seconds=600),
    ))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[])

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "destroyed"
    assert m.session_id is None  # link cleared

    s = await get_session(db_session, "sess_1")
    assert s.status == "lost"
    assert s.release_reason == "machine_disappeared"


# ---------------------------------------------------------------------------
# 3. Cold in DB but started on Fly → STOP (billing leak prevention)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_cold_db_started_fly_stops_machine(db_session, session_factory):
    """DB says cold, Fly says started → stop to prevent billing leak."""
    db_session.add(_machine("m1", "cold"))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[_fly("m1", "started")])
    svc.stop_machine = AsyncMock()

    await _run_dead_watcher_once(session_factory, svc)

    svc.stop_machine.assert_called_once_with("m1")
    # pool stays cold (machine was stopped, not promoted)
    m = await get_machine(db_session, "m1")
    assert m.pool == "cold"


@pytest.mark.asyncio
async def test_cold_db_started_fly_stop_fails_queues_destroy(db_session, session_factory):
    """DB cold, Fly started, stop_machine fails → queue for destruction."""
    db_session.add(_machine("m1", "cold"))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[_fly("m1", "started")])
    svc.stop_machine = AsyncMock(side_effect=Exception("API error"))

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "destroy_queue"


# ---------------------------------------------------------------------------
# 4. Hot in DB but stopped on Fly → demote to cold
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_hot_db_stopped_fly_demotes_to_cold(db_session, session_factory):
    """DB says hot, Fly says stopped → reset to cold."""
    db_session.add(_machine("m1", "hot"))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[_fly("m1", "stopped")])

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "cold"


# ---------------------------------------------------------------------------
# 5. Assigned machine unexpectedly stopped → session lost, machine cold
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_assigned_stopped_marks_session_lost(db_session, session_factory):
    """Assigned machine stopped on Fly → session lost, machine → cold."""
    db_session.add(_machine("m1", "assigned", session_id="sess_1"))
    db_session.add(Session(
        id="sess_1", machine_id="m1", status="live", ttl=600,
        started_at=datetime.utcnow(),
        expires_at=datetime.utcnow() + timedelta(seconds=600),
    ))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[_fly("m1", "stopped")])

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "cold"
    assert m.session_id is None

    s = await get_session(db_session, "sess_1")
    assert s.status == "lost"


@pytest.mark.asyncio
async def test_assigned_destroyed_on_fly_marks_destroyed(db_session, session_factory):
    """Assigned machine destroyed on Fly → session lost, machine → destroyed."""
    db_session.add(_machine("m1", "assigned", session_id="sess_1"))
    db_session.add(Session(
        id="sess_1", machine_id="m1", status="live", ttl=600,
        started_at=datetime.utcnow(),
        expires_at=datetime.utcnow() + timedelta(seconds=600),
    ))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[_fly("m1", "destroyed")])

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "destroyed"

    s = await get_session(db_session, "sess_1")
    assert s.status == "lost"


# ---------------------------------------------------------------------------
# 6. Starting stuck → reconcile from Fly state
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_starting_but_fly_started_promotes_hot(db_session, session_factory):
    """DB says starting, Fly says started → promote to hot."""
    db_session.add(_machine("m1", "starting"))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[_fly("m1", "started")])

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "hot"


@pytest.mark.asyncio
async def test_starting_but_fly_stopped_resets_cold(db_session, session_factory):
    """DB says starting, Fly says stopped → reset to cold."""
    db_session.add(_machine("m1", "starting"))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[_fly("m1", "stopped")])

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "cold"


# ---------------------------------------------------------------------------
# 7. Stopping stuck → reconcile from Fly state
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_stopping_fly_stopped_resets_cold(db_session, session_factory):
    """DB says stopping, Fly says stopped → cold."""
    db_session.add(_machine("m1", "stopping"))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[_fly("m1", "stopped")])

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "cold"


@pytest.mark.asyncio
async def test_stopping_fly_started_retries_stop(db_session, session_factory):
    """DB says stopping, Fly says started → retry stop, set cold."""
    db_session.add(_machine("m1", "stopping"))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[_fly("m1", "started")])
    svc.stop_machine = AsyncMock()

    await _run_dead_watcher_once(session_factory, svc)

    svc.stop_machine.assert_called_once_with("m1")
    m = await get_machine(db_session, "m1")
    assert m.pool == "cold"


# ---------------------------------------------------------------------------
# 8. Destroying stuck → re-queue or confirm
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_destroying_still_on_fly_requeues(db_session, session_factory):
    """DB says destroying, Fly says started → re-queue for retry."""
    db_session.add(_machine("m1", "destroying"))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[_fly("m1", "started")])

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "destroy_queue"


@pytest.mark.asyncio
async def test_destroying_confirmed_on_fly(db_session, session_factory):
    """DB says destroying, Fly says destroyed → confirm destroyed."""
    db_session.add(_machine("m1", "destroying"))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[_fly("m1", "destroyed")])

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "destroyed"


# ---------------------------------------------------------------------------
# 9. Health check failure → destroy queue
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_health_check_failure_queues_destroy(db_session, session_factory):
    """Hot machine with critical health check → queue for destruction."""
    db_session.add(_machine("m1", "hot"))
    await db_session.flush()

    svc = MagicMock()
    fly_data = _fly("m1", "started")
    fly_data["checks"] = [{"status": "critical", "name": "steel_health"}]
    svc.list_machines = AsyncMock(return_value=[fly_data])

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "destroy_queue"


@pytest.mark.asyncio
async def test_health_check_failure_assigned_marks_session_lost(db_session, session_factory):
    """Assigned machine with critical health → session lost, queue destroy."""
    db_session.add(_machine("m1", "assigned", session_id="sess_1"))
    db_session.add(Session(
        id="sess_1", machine_id="m1", status="live", ttl=600,
        started_at=datetime.utcnow(),
        expires_at=datetime.utcnow() + timedelta(seconds=600),
    ))
    await db_session.flush()

    svc = MagicMock()
    fly_data = _fly("m1", "started")
    fly_data["checks"] = [{"status": "critical", "name": "steel_health"}]
    svc.list_machines = AsyncMock(return_value=[fly_data])

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "destroy_queue"
    assert m.session_id is None

    s = await get_session(db_session, "sess_1")
    assert s.status == "lost"
    assert s.release_reason == "health_check_failed"


# ---------------------------------------------------------------------------
# 10. Orphan machine on Fly (no DB record) → destroyed after grace period
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_orphan_on_fly_destroyed(db_session, session_factory):
    """Machine exists on Fly but not in DB, past grace period → destroy."""
    svc = MagicMock()
    old_time = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
    svc.list_machines = AsyncMock(return_value=[
        _fly("orphan1", "started", name="browser-orphan", created_at=old_time)
    ])
    svc.destroy_machine = AsyncMock()

    await _run_dead_watcher_once(session_factory, svc)

    svc.destroy_machine.assert_called_once_with("orphan1")


@pytest.mark.asyncio
async def test_orphan_within_grace_period_not_destroyed(db_session, session_factory):
    """Machine on Fly not in DB, within grace period → do NOT destroy."""
    svc = MagicMock()
    recent = datetime.now(timezone.utc).isoformat()
    svc.list_machines = AsyncMock(return_value=[
        _fly("orphan1", "started", name="browser-orphan", created_at=recent)
    ])
    svc.destroy_machine = AsyncMock()

    await _run_dead_watcher_once(session_factory, svc)

    svc.destroy_machine.assert_not_called()


@pytest.mark.asyncio
async def test_orphan_non_browser_name_not_destroyed(db_session, session_factory):
    """Machine on Fly not in DB, name doesn't start with browser- → ignore."""
    svc = MagicMock()
    old_time = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
    svc.list_machines = AsyncMock(return_value=[
        _fly("other1", "started", name="redis-cache", created_at=old_time)
    ])
    svc.destroy_machine = AsyncMock()

    await _run_dead_watcher_once(session_factory, svc)

    svc.destroy_machine.assert_not_called()


# ---------------------------------------------------------------------------
# 11. Healthy machines are not touched
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_healthy_hot_machine_not_touched(db_session, session_factory):
    """Hot machine with healthy checks and matching Fly state → no change."""
    db_session.add(_machine("m1", "hot"))
    await db_session.flush()

    svc = MagicMock()
    fly_data = _fly("m1", "started")
    fly_data["checks"] = [{"status": "passing", "name": "steel_health"}]
    svc.list_machines = AsyncMock(return_value=[fly_data])

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "hot"


@pytest.mark.asyncio
async def test_cold_machine_actually_stopped_not_touched(db_session, session_factory):
    """Cold machine that is actually stopped on Fly → no change needed."""
    db_session.add(_machine("m1", "cold"))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[_fly("m1", "stopped")])

    await _run_dead_watcher_once(session_factory, svc)

    m = await get_machine(db_session, "m1")
    assert m.pool == "cold"


# ---------------------------------------------------------------------------
# 12. Multiple machines reconciled in one pass
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_multiple_machines_reconciled(db_session, session_factory):
    """Multiple drift scenarios resolved in a single dead_watcher pass."""
    db_session.add(_machine("m_hot_ok", "hot"))
    db_session.add(_machine("m_cold_leak", "cold"))
    db_session.add(_machine("m_gone", "hot"))
    db_session.add(_machine("m_destroying", "destroying"))
    await db_session.flush()

    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[
        _fly("m_hot_ok", "started", checks=[{"status": "passing"}]),
        _fly("m_cold_leak", "started"),
        # m_gone is NOT in fly list
        _fly("m_destroying", "started"),
    ])
    svc.stop_machine = AsyncMock()

    await _run_dead_watcher_once(session_factory, svc)

    m1 = await get_machine(db_session, "m_hot_ok")
    assert m1.pool == "hot"  # healthy, no change

    m2 = await get_machine(db_session, "m_cold_leak")
    assert m2.pool == "cold"  # stopped (billing leak fix)
    svc.stop_machine.assert_called_once_with("m_cold_leak")

    m3 = await get_machine(db_session, "m_gone")
    assert m3.pool == "destroyed"  # missing from Fly

    m4 = await get_machine(db_session, "m_destroying")
    assert m4.pool == "destroy_queue"  # re-queued
