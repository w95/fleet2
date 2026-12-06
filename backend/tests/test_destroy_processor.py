"""Stress tests for destroy_processor retry logic.

Tests the destroying intermediate state, API failure retry, and cost
calculation from hot_seconds.
"""

import pytest
import pytest_asyncio
from datetime import datetime, timedelta, timezone
from math import ceil
from unittest.mock import AsyncMock, MagicMock, patch

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.db.models import Base, Machine
from app.db.operations import get_machine, pop_destroy_queue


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
    return async_sessionmaker(
        db_engine, class_=AsyncSession, expire_on_commit=False
    )


def _machine(mid: str, pool: str, **kw) -> Machine:
    return Machine(
        id=mid, pool=pool, fly_app="fleet-browsers", region="iad",
        size="shared-cpu-2x", image="test:latest", ip="fdaa::1", **kw,
    )


class _BreakLoop(BaseException):
    """Custom exception to break out of infinite worker loops in tests.

    Inherits from BaseException (not Exception) so it is NOT caught by
    ``except Exception`` guards inside the worker loops.
    """
    pass


async def _run_destroy_processor_once(session_factory, machine_svc):
    """Run one iteration of the destroy_processor loop."""
    from app.workers.destroy_processor import destroy_processor_loop

    with patch("app.workers.destroy_processor.async_session_factory", session_factory):
        with patch("app.workers.destroy_processor.asyncio.sleep", side_effect=_BreakLoop):
            try:
                await destroy_processor_loop(machine_svc)
            except _BreakLoop:
                pass


# ---------------------------------------------------------------------------
# 1. pop_destroy_queue sets "destroying" not "destroyed"
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_pop_sets_destroying_state(db_session):
    """pop_destroy_queue sets pool to 'destroying', NOT 'destroyed'."""
    db_session.add(_machine("m1", "destroy_queue"))
    await db_session.flush()

    claim = await pop_destroy_queue(db_session)
    assert claim is not None
    m = claim.machine
    assert m.pool == "destroying"
    assert m.destroyed_at is None  # not yet final


@pytest.mark.asyncio
async def test_pop_skips_destroying(db_session):
    """pop_destroy_queue takes only destroy_queue rows. A stuck 'destroying'
    machine is the dead watcher's to requeue."""
    db_session.add(_machine("m1", "destroying"))
    await db_session.flush()

    assert await pop_destroy_queue(db_session) is None


@pytest.mark.asyncio
async def test_pop_returns_none_when_empty(db_session):
    """pop_destroy_queue returns None when no machines to destroy."""
    m = await pop_destroy_queue(db_session)
    assert m is None


# ---------------------------------------------------------------------------
# 2. Successful Fly API deletion → mark destroyed
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_successful_destroy_marks_destroyed(db_session, session_factory):
    """Fly API succeeds → machine finalized as 'destroyed' with cost."""
    db_session.add(_machine("m1", "destroy_queue", total_hot_seconds=3600))
    await db_session.commit()

    svc = MagicMock()
    svc.destroy_machine = AsyncMock()

    await _run_destroy_processor_once(session_factory, svc)

    svc.destroy_machine.assert_called_once_with("m1")

    # Re-read from DB
    async with session_factory() as db:
        m = await get_machine(db, "m1")
        assert m.pool == "destroyed"
        assert m.destroyed_at is not None
        assert m.cost_cents is not None
        assert m.cost_cents > 0


# ---------------------------------------------------------------------------
# 3. Fly API failure → return to destroy_queue for retry
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_api_failure_returns_to_queue(db_session, session_factory):
    """Fly API fails → machine returned to destroy_queue, NOT lost."""
    db_session.add(_machine("m1", "destroy_queue"))
    await db_session.commit()

    svc = MagicMock()
    svc.destroy_machine = AsyncMock(side_effect=Exception("Fly API 500"))

    await _run_destroy_processor_once(session_factory, svc)

    async with session_factory() as db:
        m = await get_machine(db, "m1")
        assert m.pool == "destroy_queue"
        assert m.destroyed_at is None  # not finalized


# ---------------------------------------------------------------------------
# 4. Cost based on hot_seconds, not total lifetime
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_cost_calculation_uses_hot_seconds(db_session, session_factory):
    """Cost = ceil(hot_seconds * hourly_rate / 3600 * 100)."""
    db_session.add(_machine("m1", "destroy_queue", total_hot_seconds=1800))  # 30 min
    await db_session.commit()

    svc = MagicMock()
    svc.destroy_machine = AsyncMock()

    with patch("app.db.operations.settings") as mock_settings:
        mock_settings.hourly_rate = 0.0092
        await _run_destroy_processor_once(session_factory, svc)

    async with session_factory() as db:
        m = await get_machine(db, "m1")
        expected = ceil(1800 * (0.0092 / 3600) * 100)
        assert m.cost_cents == expected


@pytest.mark.asyncio
async def test_zero_hot_seconds_zero_cost(db_session, session_factory):
    """Machine never ran hot → cost_cents = 0."""
    db_session.add(_machine("m1", "destroy_queue", total_hot_seconds=0))
    await db_session.commit()

    svc = MagicMock()
    svc.destroy_machine = AsyncMock()

    await _run_destroy_processor_once(session_factory, svc)

    async with session_factory() as db:
        m = await get_machine(db, "m1")
        assert m.cost_cents == 0


# ---------------------------------------------------------------------------
# 5. Remaining hot_since accumulated at destruction
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_hot_since_accumulated_on_destroy(db_session, session_factory):
    """Machine still running (hot_since set) at destroy time → accumulate."""
    hot_since = datetime.utcnow() - timedelta(seconds=120)
    db_session.add(_machine(
        "m1", "destroy_queue",
        total_hot_seconds=100,
        hot_since=hot_since,
    ))
    await db_session.commit()

    svc = MagicMock()
    svc.destroy_machine = AsyncMock()

    await _run_destroy_processor_once(session_factory, svc)

    async with session_factory() as db:
        m = await get_machine(db, "m1")
        # Should have accumulated ~120 more seconds on top of existing 100
        assert m.total_hot_seconds >= 200  # 100 + ~120
        assert m.hot_since is None


# ---------------------------------------------------------------------------
# 6. Multiple machines processed sequentially
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_processes_one_machine_per_iteration(db_session, session_factory):
    """Only one machine processed per iteration (pop is atomic)."""
    db_session.add(_machine("m1", "destroy_queue"))
    db_session.add(_machine("m2", "destroy_queue"))
    await db_session.commit()

    svc = MagicMock()
    svc.destroy_machine = AsyncMock()

    await _run_destroy_processor_once(session_factory, svc)

    # Only one should have been processed
    svc.destroy_machine.assert_called_once()
