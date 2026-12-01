"""The transition guard against real Postgres, each caller on its own
connection."""

import asyncio
from datetime import datetime, timedelta

import pytest
from sqlalchemy import select, text, update

from app.db import operations as ops
from app.db import states
from app.db.models import Machine, MachineStateTransition
from tests.pg.helpers import DEFAULT_TIMEOUT, make_machine, run_together

SLACK = 5
CALLERS = 8


async def _state(pg_sessions, machine_id: str) -> tuple[str, int]:
    async with pg_sessions() as db:
        machine = await db.get(Machine, machine_id)
        return machine.pool, machine.generation


async def _log(pg_sessions, machine_id: str) -> list[tuple[str, str]]:
    async with pg_sessions() as db:
        stmt = (
            select(MachineStateTransition)
            .where(MachineStateTransition.machine_id == machine_id)
            .order_by(MachineStateTransition.id)
        )
        return [(t.from_state, t.to_state) for t in (await db.execute(stmt)).scalars()]


async def _wait_until_blocked(pg_sessions, task: asyncio.Task) -> None:
    """Return once a backend of the test database is waiting for a lock.

    Fails if ``task`` finishes first: it then never had to wait.
    """

    async def poll() -> None:
        async with pg_sessions() as db:
            while True:
                assert not task.done(), f"did not wait: {task.result()}"
                waiting = await db.scalar(
                    text(
                        "SELECT count(*) FROM pg_stat_activity "
                        "WHERE datname = current_database() "
                        "AND wait_event_type = 'Lock'"
                    )
                )
                if waiting:
                    return
                await db.rollback()  # statistics are fixed per transaction
                await asyncio.sleep(0.02)

    await asyncio.wait_for(poll(), DEFAULT_TIMEOUT)


async def _transition_and_commit(pg_sessions, machine_id, to_state, expected, **kwargs):
    async with pg_sessions() as db:
        result = await ops.transition_machine(
            db, machine_id, to_state, expected, **kwargs
        )
        await db.commit()
        return result


@pytest.mark.parametrize(
    "first, second",
    [(states.ASSIGNED, states.COLD), (states.COLD, states.ASSIGNED)],
    ids=["assign-first", "cool-first"],
)
async def test_conflicting_transition_waits_for_the_holder_and_loses(
    pg_seed, pg_sessions, first, second
):
    await pg_seed(make_machine("m1"))

    async with pg_sessions() as holder:
        won = await ops.transition_machine(holder, "m1", first, {states.HOT})
        assert won.applied

        loser = asyncio.create_task(
            _transition_and_commit(pg_sessions, "m1", second, {states.HOT})
        )
        try:
            await _wait_until_blocked(pg_sessions, loser)
            await holder.commit()
            lost = await asyncio.wait_for(loser, DEFAULT_TIMEOUT)
        finally:
            loser.cancel()

    assert lost.applied is False
    assert lost.from_state == first
    assert lost.found_generation == 1
    assert await _state(pg_sessions, "m1") == (first, 1)
    assert await _log(pg_sessions, "m1") == [("hot", first)]


async def test_of_many_conflicting_transitions_exactly_one_applies(pg_seed, pg_sessions):
    await pg_seed(*(make_machine(f"m{i}") for i in range(5)))
    targets = [states.ASSIGNED, states.COLD]

    # Several rounds: a single round can serialise by luck.
    for n in range(5):
        machine_id = f"m{n}"
        connected = asyncio.Barrier(CALLERS)

        async def one(i: int):
            async with pg_sessions() as db:
                # Connect first, so the callers reach the row together.
                await db.execute(text("SELECT 1"))
                await connected.wait()
                result = await ops.transition_machine(
                    db, machine_id, targets[i % 2], {states.HOT}
                )
                await db.commit()
                return result

        results = await run_together(CALLERS, one)

        winners = [r for r in results if r.applied]
        assert len(winners) == 1, results
        winner = winners[0]
        assert winner.generation == 1
        for lost in results:
            if lost is not winner:
                assert (lost.from_state, lost.found_generation) == (winner.to_state, 1)
        assert await _state(pg_sessions, machine_id) == (winner.to_state, 1)
        assert await _log(pg_sessions, machine_id) == [("hot", winner.to_state)]


async def _claim_cold_and_commit(pg_sessions) -> int:
    async with pg_sessions() as db:
        claim = await ops.claim_cold_machine(db)
        await db.commit()
        return claim.generation


async def test_old_generation_is_rejected_after_reset_and_reclaim(pg_seed, pg_sessions):
    await pg_seed(make_machine("m1", pool="cold"))
    a_generation = await _claim_cold_and_commit(pg_sessions)

    assert await _transition_and_commit(
        pg_sessions, "m1", states.COLD, {states.STARTING}
    )
    b_generation = await _claim_cold_and_commit(pg_sessions)
    assert b_generation > a_generation

    late = await _transition_and_commit(
        pg_sessions,
        "m1",
        states.ASSIGNED,
        {states.STARTING},  # the state matches; only the generation does not
        expected_generation=a_generation,
    )

    assert late.applied is False
    assert late.from_state == "starting"
    assert late.found_generation == b_generation
    assert await _state(pg_sessions, "m1") == ("starting", b_generation)
    assert await _log(pg_sessions, "m1") == [
        ("cold", "starting"),
        ("starting", "cold"),
        ("cold", "starting"),
    ]


async def test_old_generation_is_rejected_while_the_reclaim_is_uncommitted(
    pg_seed, pg_sessions
):
    """The late write arrives while the reset and re-claim are still open: it
    must wait for them and then judge the row they left."""
    await pg_seed(make_machine("m1", pool="cold"))
    a_generation = await _claim_cold_and_commit(pg_sessions)

    async with pg_sessions() as other:
        assert await ops.transition_machine(other, "m1", states.COLD, {states.STARTING})
        reclaim = await ops.claim_cold_machine(other)

        late = asyncio.create_task(
            _transition_and_commit(
                pg_sessions,
                "m1",
                states.ASSIGNED,
                {states.STARTING},
                expected_generation=a_generation,
            )
        )
        try:
            await _wait_until_blocked(pg_sessions, late)
            await other.commit()
            result = await asyncio.wait_for(late, DEFAULT_TIMEOUT)
        finally:
            late.cancel()

    assert result.applied is False
    assert result.found_generation == reclaim.generation
    assert await _state(pg_sessions, "m1") == ("starting", reclaim.generation)


def _assert_now(stamp: datetime) -> None:
    assert abs((datetime.utcnow() - stamp).total_seconds()) < SLACK, stamp


@pytest.mark.parametrize("zone", ["America/New_York", "Asia/Dubai"])
async def test_times_are_utc_whatever_the_session_time_zone(pg_seed, pg_sessions, zone):
    await pg_seed(make_machine("m1", pool="cold"))

    # One transaction throughout, so every statement runs in this time zone.
    async with pg_sessions() as db:
        await db.execute(text(f"SET LOCAL TIME ZONE '{zone}'"))
        assert await db.scalar(text("SHOW TIME ZONE")) == zone

        _assert_now(await ops.db_utc_now(db))

        assert await ops.transition_machine(db, "m1", states.HOT, {states.COLD})
        machine = await db.get(Machine, "m1", populate_existing=True)
        _assert_now(machine.state_changed_at)
        _assert_now(machine.hot_since)

        # Half a second extra: elapsed time is floored to whole seconds, and
        # the database's clock need not match this process's exactly.
        await db.execute(
            update(Machine)
            .where(Machine.id == "m1")
            .values(hot_since=datetime.utcnow() - timedelta(seconds=120.5))
        )
        assert await ops.transition_machine(db, "m1", states.COLD, {states.HOT})
        machine = await db.get(Machine, "m1", populate_existing=True)
        assert 120 <= machine.total_hot_seconds <= 120 + SLACK
        assert machine.hot_since is None

        assert await ops.finalize_destroyed(db, "m1", {states.COLD})
        machine = await db.get(Machine, "m1", populate_existing=True)
        _assert_now(machine.destroyed_at)
        await db.commit()


async def test_state_changed_at_is_the_time_of_the_call_not_of_the_transaction(
    pg_seed, pg_sessions
):
    await pg_seed(make_machine("m1", pool="cold"))

    async with pg_sessions() as db:
        began = await db.scalar(text("SELECT timezone('UTC', now())"))
        await asyncio.sleep(0.3)
        assert await ops.transition_machine(db, "m1", states.HOT, {states.COLD})
        machine = await db.get(Machine, "m1", populate_existing=True)

        assert machine.state_changed_at - began >= timedelta(seconds=0.25)
