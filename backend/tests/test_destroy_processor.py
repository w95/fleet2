"""The destroy processor: pop and commit, delete with nothing open, finalise
guarded on the pop's generation."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from sqlalchemy import update

from app.db.models import Machine
from app.workers import destroy_processor, phases
from app.workers.destroy_processor import process_one
from tests.worker_support import (
    ago,
    commit,
    cost_cents,
    events,
    file_engine,
    fly_service,
    machine,
    row,
    session,
    session_row,
    sessions_for,
    transitions,
)
from tests.leader_support import AlwaysLeads


@pytest_asyncio.fixture
async def factory(tmp_path):
    engine = await file_engine(tmp_path / "processor.db")
    yield sessions_for(engine)
    await engine.dispose()


async def test_success_finalises_with_the_cost(factory):
    await commit(
        factory,
        machine("m1", "destroy_queue", total_hot_seconds=100, hot_since=ago(600.5)),
    )
    svc = fly_service()

    assert await process_one(svc, factory) == "m1"

    svc.destroy_machine.assert_awaited_once_with("m1")
    after = await row(factory, "m1")
    assert (after.pool, after.generation) == ("destroyed", 2)
    assert 700 <= after.total_hot_seconds <= 705
    assert after.hot_since is None
    assert after.destroyed_at is not None
    assert after.cost_cents == cost_cents(after.total_hot_seconds)
    assert after.cost_cents > 0
    assert await transitions(factory, "m1") == [
        ("destroy_queue", "destroying", "destroy_processor"),
        ("destroying", "destroyed", "destroy_processor"),
    ]
    assert await events(factory) == [("machine_destroyed", "m1", None)]


async def test_a_machine_that_never_ran_costs_nothing(factory):
    await commit(factory, machine("m1", "destroy_queue"))

    await process_one(fly_service(), factory)

    assert (await row(factory, "m1")).cost_cents == 0


async def test_cost_uses_the_hourly_rate_on_running_seconds(factory):
    await commit(factory, machine("m1", "destroy_queue", total_hot_seconds=1800))

    with patch("app.db.operations.settings", SimpleNamespace(hourly_rate=36.0)):
        await process_one(fly_service(), factory)

    # 1800 s at 36 an hour is 18, in cents.
    assert (await row(factory, "m1")).cost_cents == 1800


async def test_the_pop_is_committed_before_the_delete(factory):
    await commit(factory, machine("m1", "destroy_queue"))
    seen = []
    svc = fly_service()

    async def destroy(machine_id):
        stored = await row(factory, machine_id)
        seen.append((stored.pool, stored.generation, stored.destroyed_at))

    svc.destroy_machine = AsyncMock(side_effect=destroy)

    await process_one(svc, factory)

    assert seen == [("destroying", 1, None)]


async def test_a_failed_delete_leaves_the_machine_destroying(factory):
    await commit(
        factory,
        machine("m1", "destroy_queue", generation=4, state_changed_at=ago(3600)),
        machine("m2", "destroy_queue", state_changed_at=ago(60)),
    )
    svc = fly_service()
    svc.destroy_machine = AsyncMock(side_effect=[Exception("Fly API 500"), None])

    assert await process_one(svc, factory) == "m1"

    failed = await row(factory, "m1")
    assert (failed.pool, failed.generation) == ("destroying", 5)  # the pop only
    assert failed.destroyed_at is None
    assert failed.cost_cents is None
    assert await events(factory) == []

    # It does not come round again; the next machine does.
    assert await process_one(svc, factory) == "m2"
    assert (await row(factory, "m2")).pool == "destroyed"
    assert (await row(factory, "m1")).pool == "destroying"


async def test_the_queue_is_taken_oldest_first_unstamped_before_all(factory):
    # IDs run against the expected order.
    await commit(
        factory,
        machine("m_a_newest", "destroy_queue", state_changed_at=ago(60)),
        machine("m_b_oldest", "destroy_queue", state_changed_at=ago(3600)),
        machine("m_c_unstamped", "destroy_queue"),
    )
    svc = fly_service()

    done = [await process_one(svc, factory) for _ in range(4)]

    assert done == ["m_c_unstamped", "m_b_oldest", "m_a_newest", None]
    assert [c.args[0] for c in svc.destroy_machine.await_args_list] == done[:3]


async def test_an_empty_queue_calls_nothing(factory):
    await commit(factory, machine("m1", "destroying"), machine("m2", "hot"))
    svc = fly_service()

    assert await process_one(svc, factory) is None

    svc.destroy_machine.assert_not_called()
    assert (await row(factory, "m1")).generation == 0


@pytest.mark.parametrize(
    "change",
    [
        # Requeued meanwhile.
        dict(pool="destroy_queue", generation=2),
        # Requeued and popped again: the same state, another claim.
        dict(generation=3),
        # Another state at the same generation.
        dict(pool="destroy_queue"),
    ],
    ids=["requeued", "popped-again", "other-state"],
)
async def test_a_machine_that_moved_on_is_not_finalised(factory, change):
    await commit(factory, machine("m1", "destroy_queue"))
    svc = fly_service()

    async def move_on(machine_id):
        async with factory() as db:
            await db.execute(update(Machine).values(**change))
            await db.commit()

    svc.destroy_machine = AsyncMock(side_effect=move_on)

    assert await process_one(svc, factory) == "m1"

    after = await row(factory, "m1")
    assert after.pool == change.get("pool", "destroying")
    assert after.generation == change.get("generation", 1)
    assert after.destroyed_at is None
    assert after.cost_cents is None
    assert await events(factory) == []


class _BreakLoop(BaseException):
    pass


async def test_the_loop_processes_one_machine_per_step(factory, monkeypatch):
    await commit(
        factory, machine("m1", "destroy_queue"), machine("m2", "destroy_queue")
    )
    sleeps = []

    async def sleep(seconds):
        sleeps.append(seconds)
        raise _BreakLoop

    monkeypatch.setattr(destroy_processor, "asyncio", SimpleNamespace(sleep=sleep))
    svc = fly_service()

    with pytest.raises(_BreakLoop):
        await destroy_processor.destroy_processor_loop(svc, factory, leadership=AlwaysLeads())

    svc.destroy_machine.assert_awaited_once()
    assert sleeps == [destroy_processor.INTERVAL_SECONDS]


# ---------------------------------------------------------------------------
# A claim lost, or a phase out of time
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "takeover",
    [dict(pool="destroy_queue"), dict(generation=9), dict(pool="cold", generation=9)],
    ids=["other-state-same-generation", "same-state-other-generation", "both"],
)
async def test_a_pop_taken_over_before_the_delete_sends_nothing(
    factory, monkeypatch, caplog, takeover
):
    await commit(factory, machine("m1", "destroy_queue"))
    real = phases.read_claim

    async def take_over_then_read(db, machine_id):
        async with factory() as other:
            await other.execute(update(Machine).values(**takeover))
            await other.commit()
        return await real(db, machine_id)

    monkeypatch.setattr(phases, "read_claim", take_over_then_read)
    svc = fly_service()

    assert await process_one(svc, factory) == "m1"

    svc.destroy_machine.assert_not_called()
    after = await row(factory, "m1")
    assert after.pool == takeover.get("pool", "destroying")
    assert after.generation == takeover.get("generation", 1)
    assert after.destroyed_at is None
    assert await events(factory) == []
    assert "not deleting it" in caplog.text
    # It does not go on as if the delete had happened.
    assert "destroyed on Fly" not in caplog.text


async def test_a_delete_that_hangs_is_abandoned(factory, monkeypatch):
    await commit(factory, machine("m1", "destroy_queue"))
    monkeypatch.setattr(phases, "FLY_PHASE_SECONDS", 0.1)
    never = asyncio.Event()
    svc = fly_service()

    async def hang(machine_id):
        await never.wait()

    svc.destroy_machine = AsyncMock(side_effect=hang)

    assert await asyncio.wait_for(process_one(svc, factory), 5) == "m1"

    assert (await row(factory, "m1")).pool == "destroying"
    assert await events(factory) == []


# ---------------------------------------------------------------------------
# The session of a destroyed machine
# ---------------------------------------------------------------------------


async def test_the_live_session_of_a_destroyed_machine_is_lost(factory):
    # What an admin destroy of an assigned machine leaves behind.
    await commit(
        factory,
        machine("m1", "destroy_queue", session_id="s1"),
        session("s1", "m1"),
        session("s_unlinked", "m1"),
    )

    await process_one(fly_service(), factory)

    after = await row(factory, "m1")
    assert (after.pool, after.session_id) == ("destroyed", None)
    ended = await session_row(factory, "s1")
    assert (ended.status, ended.release_reason) == ("lost", "machine_destroyed")
    assert ended.released_at is not None
    assert (await session_row(factory, "s_unlinked")).status == "live"
    assert await events(factory) == [
        ("session_lost", "m1", "s1"),
        ("machine_destroyed", "m1", None),
    ]


@pytest.mark.parametrize(
    "status, bound_to",
    [("released", "m1"), ("pending", "m1"), ("live", "m_other")],
    ids=["released", "pending", "bound-elsewhere"],
)
async def test_other_sessions_are_not_touched(factory, status, bound_to):
    await commit(
        factory,
        machine("m1", "destroy_queue", session_id="s1"),
        session("s1", bound_to, status),
    )
    before = await session_row(factory, "s1")

    await process_one(fly_service(), factory)

    assert await session_row(factory, "s1") == before
    assert (await row(factory, "m1")).session_id is None
    assert await events(factory) == [("machine_destroyed", "m1", None)]


async def test_a_refused_finalise_leaves_the_session(factory):
    await commit(
        factory,
        machine("m1", "destroy_queue", session_id="s1"),
        session("s1", "m1"),
    )
    svc = fly_service()

    async def move_on(machine_id):
        async with factory() as db:
            await db.execute(update(Machine).values(generation=9))
            await db.commit()

    svc.destroy_machine = AsyncMock(side_effect=move_on)

    await process_one(svc, factory)

    assert (await session_row(factory, "s1")).status == "live"
    assert (await row(factory, "m1")).session_id == "s1"
    assert await events(factory) == []


# Seconds since the pop. 87 leaves less than the margin.
@pytest.mark.parametrize("age", [87, 90, 600])
async def test_an_aged_pop_sends_no_delete(factory, monkeypatch, age):
    await commit(factory, machine("m1", "destroy_queue"))
    real = phases.read_claim

    async def age_then_read(db, machine_id):
        async with factory() as other:
            # Same state and generation, only older.
            await other.execute(update(Machine).values(state_changed_at=ago(age)))
            await other.commit()
        return await real(db, machine_id)

    monkeypatch.setattr(phases, "read_claim", age_then_read)
    svc = fly_service()

    assert await process_one(svc, factory) == "m1"

    svc.destroy_machine.assert_not_called()
    after = await row(factory, "m1")
    assert (after.pool, after.generation) == ("destroying", 1)
    assert await events(factory) == []


async def test_a_delete_that_outlasts_the_claim_is_cancelled(factory, monkeypatch):
    await commit(factory, machine("m1", "destroy_queue"))
    # The new claim has 90s; all but 0.3s of it margin.
    monkeypatch.setattr(phases, "DEADLINE_MARGIN_SECONDS", 89.7)
    svc = fly_service()

    async def hang(machine_id):
        await asyncio.Event().wait()

    svc.destroy_machine = AsyncMock(side_effect=hang)

    assert await asyncio.wait_for(process_one(svc, factory), 5) == "m1"

    svc.destroy_machine.assert_awaited_once()
    assert (await row(factory, "m1")).pool == "destroying"


@pytest.mark.parametrize("delay, sent", [(2.5, False), (0.1, True)], ids=["slow", "quick"])
async def test_a_slow_recheck_cannot_stretch_the_pop(factory, monkeypatch, delay, sent):
    """About 2s are left when the clock is sampled; the delay comes after."""
    await commit(factory, machine("m1", "destroy_queue"))
    monkeypatch.setattr(phases, "DEADLINE_SECONDS", 3)
    monkeypatch.setattr(phases, "DEADLINE_MARGIN_SECONDS", 0.5)
    real = phases.read_claim

    async def read_then_wait(db, machine_id):
        async with factory() as other:
            await other.execute(update(Machine).values(state_changed_at=ago(1)))
            await other.commit()
        found = await real(db, machine_id)
        await asyncio.sleep(delay)
        return found

    monkeypatch.setattr(phases, "read_claim", read_then_wait)
    svc = fly_service()

    await process_one(svc, factory)

    assert svc.destroy_machine.await_count == (1 if sent else 0)
    assert (await row(factory, "m1")).pool == ("destroyed" if sent else "destroying")
