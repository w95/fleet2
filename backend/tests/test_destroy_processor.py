"""The destroy processor: pop and commit, delete with nothing open, finalise
guarded on the pop's generation."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from sqlalchemy import update

from app.db.models import Machine
from app.workers import destroy_processor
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
    sessions_for,
    transitions,
)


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
        await destroy_processor.destroy_processor_loop(svc, factory)

    svc.destroy_machine.assert_awaited_once()
    assert sleeps == [destroy_processor.INTERVAL_SECONDS]
