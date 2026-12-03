"""Tests for database operations."""

import pytest
import pytest_asyncio
from sqlalchemy import delete, update
from datetime import datetime, timedelta, timezone

from app.db.operations import (
    claim_cold_machine,
    claim_hot_machine,
    count_machines_by_pool,
    create_machine_record,
    create_session_record,
    end_live_sessions,
    expired_session_ids,
    get_machine,
    get_pool_config,
    get_session,
    is_lock_timeout,
    list_machines,
    list_sessions,
    lock_pool_config,
    pop_destroy_queue,
    record_pool_event,
    record_state_transition,
    set_lock_timeout,
    transition_machine,
    update_session_status,
    upsert_pool_config,
)
from app.db.models import Machine, PoolConfig, Session


@pytest.mark.asyncio
async def test_create_machine_record(db_session):
    machine = await create_machine_record(
        db_session,
        machine_id="m_test",
        fly_app="fleet-browsers",
        region="iad",
        size="shared-cpu-2x",
        image="test:latest",
        ip="fdaa::1",
        pool="cold",
    )
    assert machine.id == "m_test"
    assert machine.pool == "cold"
    assert machine.region == "iad"


@pytest.mark.asyncio
async def test_get_machine(db_session):
    await create_machine_record(
        db_session,
        machine_id="m_lookup",
        fly_app="fleet-browsers",
        region="iad",
        size="shared-cpu-2x",
        image="test:latest",
    )
    machine = await get_machine(db_session, "m_lookup")
    assert machine is not None
    assert machine.id == "m_lookup"

    missing = await get_machine(db_session, "nonexistent")
    assert missing is None


@pytest.mark.asyncio
async def test_claim_hot_machine(db_session, seed_machines):
    claim = await claim_hot_machine(db_session)
    assert claim is not None
    machine = claim.machine
    assert claim.generation == machine.generation == 1
    assert machine.pool == "assigned"
    assert machine.id in ("m_hot1", "m_hot2")


@pytest.mark.asyncio
async def test_claim_cold_machine(db_session, seed_machines):
    claim = await claim_cold_machine(db_session)
    assert claim is not None
    machine = claim.machine
    assert machine.pool == "starting"
    assert machine.id == "m_cold1"


@pytest.mark.asyncio
async def test_count_machines_by_pool(db_session, seed_machines):
    counts = await count_machines_by_pool(db_session)
    assert counts.get("hot", 0) == 2
    assert counts.get("cold", 0) == 1
    assert counts.get("assigned", 0) == 1


@pytest.mark.asyncio
async def test_transition_machine(db_session, seed_machines):
    result = await transition_machine(
        db_session, "m_hot1", "assigned", {"hot"}, reason="test"
    )
    assert result.applied
    machine = await get_machine(db_session, "m_hot1")
    assert machine.pool == "assigned"
    assert machine.generation == result.generation == 1


@pytest.mark.asyncio
async def test_pop_destroy_queue(db_session):
    await create_machine_record(
        db_session,
        machine_id="m_destroy",
        fly_app="fleet-browsers",
        region="iad",
        size="shared-cpu-2x",
        image="test:latest",
        pool="destroy_queue",
    )
    claim = await pop_destroy_queue(db_session)
    assert claim is not None
    machine = claim.machine
    assert machine.id == "m_destroy"
    assert machine.pool == "destroying"


@pytest.mark.asyncio
async def test_create_and_get_session(db_session, seed_machines):
    session = await create_session_record(
        db_session,
        session_id="sess_new",
        machine_id="m_hot1",
        api_key="test-key",
        ttl=600,
    )
    assert session.id == "sess_new"
    assert session.status == "pending"

    fetched = await get_session(db_session, "sess_new")
    assert fetched is not None
    assert fetched.machine_id == "m_hot1"


@pytest.mark.asyncio
async def test_expired_session_ids(db_session, seed_machines):
    now = datetime.now(timezone.utc)
    # Create an expired session
    await create_session_record(
        db_session,
        session_id="sess_expired",
        machine_id="m_hot2",
        ttl=60,
    )
    session = await get_session(db_session, "sess_expired")
    session.status = "live"
    session.expires_at = now - timedelta(seconds=10)
    await db_session.flush()

    expired = await expired_session_ids(db_session)
    assert expired == ["sess_expired"]


@pytest.mark.asyncio
async def test_update_session_status(db_session, seed_machines, seed_sessions):
    session = await update_session_status(
        db_session, "sess_test1", "released", "test_release"
    )
    assert session is not None
    assert session.status == "released"
    assert session.release_reason == "test_release"
    assert session.released_at is not None


@pytest.mark.asyncio
async def test_list_machines(db_session, seed_machines):
    machines = await list_machines(db_session)
    assert len(machines) == 4

    hot_machines = await list_machines(db_session, pool="hot")
    assert len(hot_machines) == 2


@pytest.mark.asyncio
async def test_list_sessions(db_session, seed_machines, seed_sessions):
    sessions = await list_sessions(db_session)
    assert len(sessions) >= 1

    live = await list_sessions(db_session, status="live")
    assert len(live) >= 1


@pytest.mark.asyncio
async def test_record_state_transition(db_session, seed_machines):
    await record_state_transition(
        db_session, "m_hot1", "hot", "assigned", "test"
    )
    # No error means success


@pytest.mark.asyncio
async def test_record_pool_event(db_session):
    await record_pool_event(
        db_session,
        event_type="test_event",
        machine_id="m_1",
        details="test details",
    )
    # No error means success


# ---------------------------------------------------------------------------
# Ending every live session, and the pool configuration row
# ---------------------------------------------------------------------------


async def test_end_live_sessions_ends_all_of_them_and_nothing_else(db_session):
    # More than list_sessions returns by default.
    live = {f"s_live{i:03}" for i in range(130)}
    others = {"pending", "released", "expired", "lost"}
    db_session.add_all(
        [Session(id=i, status="live", ttl=600) for i in live]
        + [Session(id=f"s_{s}", status=s, ttl=600) for s in others]
    )
    await db_session.flush()

    ended = await end_live_sessions(db_session, "released", "why")

    assert sorted(ended) == sorted(live)
    stored = {
        s.id: (s.status, s.release_reason, s.released_at is not None)
        for s in await list_sessions(db_session, limit=1000)
    }
    for session_id in live:
        assert stored[session_id] == ("released", "why", True)
    for status in others:
        assert stored[f"s_{status}"] == (status, None, False)


async def test_end_live_sessions_with_none_live(db_session):
    assert await end_live_sessions(db_session, "released", "why") == []


async def _without_the_row(db_session):
    """The schema fixture seeds row 1, as migration 0002 does; these tests
    are about a database that lacks it."""
    await db_session.execute(delete(PoolConfig))
    await db_session.flush()


async def test_lock_pool_config_requires_the_row(db_session):
    await _without_the_row(db_session)
    with pytest.raises(RuntimeError, match="pool_config"):
        await lock_pool_config(db_session)


async def test_upsert_pool_config_does_not_insert(db_session):
    await _without_the_row(db_session)
    with pytest.raises(RuntimeError, match="pool_config"):
        await upsert_pool_config(db_session, paused=True)

    assert await get_pool_config(db_session) is None


async def test_the_shared_lock_requires_the_row_like_the_exclusive_one(db_session):
    """An allocation must not go ahead where pool stop could not run."""
    from app.db.operations import allocation_paused, lock_pool_config_shared

    await _without_the_row(db_session)

    with pytest.raises(RuntimeError, match="pool_config"):
        await lock_pool_config_shared(db_session)
    with pytest.raises(RuntimeError, match="pool_config"):
        await allocation_paused(db_session)


async def test_upsert_pool_config_updates_the_row(db_session):
    await db_session.execute(update(PoolConfig).values(paused=False, warm_pool_min=3))
    await db_session.flush()

    await upsert_pool_config(db_session, paused=True)

    config = await get_pool_config(db_session)
    assert (config.paused, config.warm_pool_min) == (True, 3)


# ---------------------------------------------------------------------------
# Lock waits (the Postgres side is in tests/pg/)
# ---------------------------------------------------------------------------


class _PgError(Exception):
    def __init__(self, sqlstate):
        super().__init__(sqlstate)
        self.sqlstate = sqlstate


def _wrapped(sqlstate: str, how: str) -> Exception:
    outer = Exception("wrapped")
    if how == "orig":
        outer.orig = _PgError(sqlstate)
    elif how == "cause":
        outer.__cause__ = _PgError(sqlstate)
    else:
        outer.orig = Exception("dbapi")
        outer.orig.__cause__ = _PgError(sqlstate)
    return outer


@pytest.mark.parametrize("how", ["orig", "cause", "orig-then-cause"])
def test_is_lock_timeout_looks_through_wrappers(how):
    assert is_lock_timeout(_wrapped("55P03", how))
    assert not is_lock_timeout(_wrapped("23505", how))


def test_is_lock_timeout_on_other_errors():
    assert is_lock_timeout(_PgError("55P03"))
    assert not is_lock_timeout(RuntimeError("lock timeout"))
    assert not is_lock_timeout(TimeoutError())


async def test_set_lock_timeout_does_nothing_on_sqlite(db_session):
    await set_lock_timeout(db_session)
