"""Concurrent claims against real Postgres, each caller on its own connection."""

import asyncio

import pytest
from sqlalchemy import select

from app.db.models import Machine
from app.db.operations import (
    claim_cold_machine,
    claim_hot_machine,
    pop_destroy_queue,
)
from tests.pg.helpers import DEFAULT_TIMEOUT, make_machine, run_together
from tests.pg.safety import assert_test_database

CALLERS = 8
CLAIMABLE = 3


async def _snapshot(pg_sessions) -> dict[str, tuple]:
    """Committed state of every machine, read through a new session."""
    async with pg_sessions() as db:
        machines = (await db.execute(select(Machine))).scalars().all()
        return {
            m.id: (m.pool, m.session_id, m.hot_since, m.destroyed_at) for m in machines
        }


async def _claim_concurrently(pg_sessions, claim, *, hold: bool) -> list[str | None]:
    """Run ``claim`` from CALLERS sessions at once; return the id each one got.

    With ``hold``, no caller commits until every caller has made its claim, so
    all the winners' transactions are open at the same time. This is how
    today's callers behave: they keep the transaction across the Fly call.
    """
    everyone_claimed = asyncio.Barrier(CALLERS)

    async def one(_: int) -> str | None:
        async with pg_sessions() as db:
            claimed = await claim(db)
            machine_id = claimed.machine.id if claimed else None
            if hold:
                # A caller that blocks on another's row lock never gets here,
                # so the barrier times out instead of hanging the run.
                await asyncio.wait_for(everyone_claimed.wait(), DEFAULT_TIMEOUT)
            await db.commit()
            return machine_id

    return await run_together(CALLERS, one)


def _assert_claimed_once(results, claimable_ids, before, after, new_pool) -> None:
    winners = [machine_id for machine_id in results if machine_id is not None]
    assert len(winners) == len(claimable_ids), results
    assert len(set(winners)) == len(winners), f"a machine was claimed twice: {results}"
    assert set(winners) == claimable_ids

    assert after.keys() == before.keys()
    for machine_id, state in after.items():
        if machine_id in claimable_ids:
            assert state[0] == new_pool, machine_id
        else:
            assert state == before[machine_id], machine_id


@pytest.mark.parametrize("hold", [True, False], ids=["held-open", "commit-at-once"])
async def test_concurrent_claim_hot_machine_claims_each_machine_once(
    pg_seed, pg_sessions, hold
):
    hot_ids = {f"m_hot{i}" for i in range(CLAIMABLE)}
    await pg_seed(
        *(make_machine(machine_id) for machine_id in sorted(hot_ids)),
        make_machine("m_cold", pool="cold"),
        make_machine("m_assigned", pool="assigned", session_id="sess_other"),
        make_machine("m_queued", pool="destroy_queue"),
    )
    before = await _snapshot(pg_sessions)

    results = await _claim_concurrently(pg_sessions, claim_hot_machine, hold=hold)

    after = await _snapshot(pg_sessions)
    _assert_claimed_once(results, hot_ids, before, after, "assigned")


@pytest.mark.parametrize("hold", [True, False], ids=["held-open", "commit-at-once"])
async def test_concurrent_claim_cold_machine_claims_each_machine_once(
    pg_seed, pg_sessions, hold
):
    cold_ids = {f"m_cold{i}" for i in range(CLAIMABLE)}
    await pg_seed(
        *(make_machine(machine_id, pool="cold") for machine_id in sorted(cold_ids)),
        make_machine("m_hot", pool="hot"),
        make_machine("m_starting", pool="starting"),
        make_machine("m_queued", pool="destroy_queue"),
    )
    before = await _snapshot(pg_sessions)

    results = await _claim_concurrently(pg_sessions, claim_cold_machine, hold=hold)

    after = await _snapshot(pg_sessions)
    _assert_claimed_once(results, cold_ids, before, after, "starting")


@pytest.mark.parametrize("hold", [True, False], ids=["held-open", "commit-at-once"])
async def test_concurrent_pop_destroy_queue_pops_each_machine_once(
    pg_seed, pg_sessions, hold
):
    queued_ids = {f"m_queued{i}" for i in range(CLAIMABLE)}
    await pg_seed(
        *(make_machine(machine_id, pool="destroy_queue") for machine_id in sorted(queued_ids)),
        make_machine("m_hot", pool="hot"),
        make_machine("m_cold", pool="cold"),
        make_machine("m_destroying", pool="destroying"),
        make_machine("m_destroyed", pool="destroyed"),
    )
    before = await _snapshot(pg_sessions)

    results = await _claim_concurrently(pg_sessions, pop_destroy_queue, hold=hold)

    after = await _snapshot(pg_sessions)
    _assert_claimed_once(results, queued_ids, before, after, "destroying")


async def test_server_side_check_accepts_the_test_database(pg_engine, pg_url):
    async with pg_engine.connect() as conn:
        name = await assert_test_database(conn)

    assert name == pg_url.database
    assert name.endswith("_test")
