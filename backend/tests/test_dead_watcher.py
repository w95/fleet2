"""The dead watcher: the reconcile table, the deadline, claim before act, one
transaction per repair, and orphans.

Concurrency against real Postgres is in tests/pg/test_reconciliation.py.
"""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from sqlalchemy import update

from app.db import states
from app.db.models import Machine
from app.workers import dead_watcher
from app.workers.dead_watcher import (
    FINALIZE,
    MOVE,
    STOP,
    MachineSnapshot,
    Repair,
    apply_repair,
    decide,
    destroy_orphans,
    run_once,
    take_snapshot,
)
from tests.worker_support import (
    ago,
    commit,
    cost_cents,
    events,
    file_engine,
    fly,
    fly_service,
    machine,
    row,
    session,
    session_row,
    sessions_for,
    transitions,
)

NOW = datetime(2026, 1, 1, 12, 0, 0)


@pytest_asyncio.fixture
async def factory(tmp_path):
    engine = await file_engine(tmp_path / "watcher.db")
    yield sessions_for(engine)
    await engine.dispose()


def _snap(pool: str, age: float | None = 1000, **overrides) -> MachineSnapshot:
    fields = dict(
        id="m1",
        pool=pool,
        generation=3,
        state_changed_at=None if age is None else NOW - timedelta(seconds=age),
        session_id="s1" if pool == "assigned" else None,
    )
    fields.update(overrides)
    return MachineSnapshot(**fields)


def _fly_for(seen: str | None) -> dict | None:
    """``None`` is not listed; "critical" is started with a failing check."""
    if seen is None:
        return None
    if seen == "critical":
        return fly("m1", "started", critical=True)
    return fly("m1", seen)


# (database state, Fly) -> action, new state, transition reason, session
# reason, event
GONE = "missing_from_fly_api"
TABLE = [
    ("provisioning", "started", MOVE, "destroy_queue", "provisioning_timeout", "machine_lost", "machine_state_reconciled"),
    ("provisioning", "stopped", MOVE, "destroy_queue", "provisioning_timeout", "machine_lost", "machine_state_reconciled"),
    ("provisioning", None, MOVE, "destroy_queue", "provisioning_timeout", "machine_lost", "machine_state_reconciled"),
    ("starting", "started", MOVE, "hot", "dead_watcher_reconcile", "machine_lost", "machine_state_reconciled"),
    ("starting", "stopped", MOVE, "cold", "dead_watcher_reconcile", "machine_lost", "machine_state_reconciled"),
    ("starting", "created", MOVE, "destroy_queue", "start_stuck: fly=created", "machine_lost", "machine_state_reconciled"),
    ("starting", None, FINALIZE, "destroyed", GONE, "machine_disappeared", "machine_lost"),
    ("starting", "destroyed", FINALIZE, "destroyed", "destroyed_on_fly", "machine_destroyed", "machine_lost"),
    ("stopping", "stopped", MOVE, "cold", "dead_watcher_reconcile", "machine_lost", "machine_state_reconciled"),
    ("stopping", "started", STOP, "stopping", "retry_stop", "machine_lost", "machine_stop_retried"),
    ("stopping", None, FINALIZE, "destroyed", GONE, "machine_disappeared", "machine_lost"),
    ("stopping", "destroyed", FINALIZE, "destroyed", "destroyed_on_fly", "machine_destroyed", "machine_lost"),
    ("destroying", "started", MOVE, "destroy_queue", "retry_destroy", "machine_lost", "machine_state_reconciled"),
    ("destroying", "stopped", MOVE, "destroy_queue", "retry_destroy", "machine_lost", "machine_state_reconciled"),
    ("destroying", None, FINALIZE, "destroyed", "confirmed_destroyed", "machine_lost", "machine_destroyed"),
    ("destroying", "destroyed", FINALIZE, "destroyed", "confirmed_destroyed", "machine_lost", "machine_destroyed"),
    ("destroy_queue", None, FINALIZE, "destroyed", "confirmed_destroyed", "machine_lost", "machine_destroyed"),
    ("destroy_queue", "destroyed", FINALIZE, "destroyed", "confirmed_destroyed", "machine_lost", "machine_destroyed"),
    ("cold", "started", STOP, "stopping", "billing_leak", "machine_lost", "billing_leak_stopped"),
    ("cold", None, FINALIZE, "destroyed", GONE, "machine_disappeared", "machine_lost"),
    ("cold", "destroyed", FINALIZE, "destroyed", "destroyed_on_fly", "machine_destroyed", "machine_lost"),
    ("hot", "stopped", MOVE, "cold", "dead_watcher_reconcile", "machine_lost", "machine_state_reconciled"),
    ("hot", "stopping", MOVE, "stopping", "dead_watcher_reconcile", "machine_lost", "machine_state_reconciled"),
    ("hot", None, FINALIZE, "destroyed", GONE, "machine_disappeared", "machine_lost"),
    ("hot", "destroyed", FINALIZE, "destroyed", "destroyed_on_fly", "machine_destroyed", "machine_lost"),
    ("hot", "critical", MOVE, "destroy_queue", "health_check_failed", "machine_lost", "machine_unhealthy"),
    ("assigned", "stopped", MOVE, "cold", "unexpected_stopped", "machine_stopped", "machine_unexpected_state"),
    ("assigned", "stopping", MOVE, "stopping", "unexpected_stopping", "machine_stopping", "machine_unexpected_state"),
    ("assigned", None, FINALIZE, "destroyed", GONE, "machine_disappeared", "machine_lost"),
    ("assigned", "destroyed", FINALIZE, "destroyed", "destroyed_on_fly", "machine_destroyed", "machine_lost"),
    ("assigned", "critical", MOVE, "destroy_queue", "health_check_failed", "health_check_failed", "machine_unhealthy"),
]
TABLE_IDS = [f"{r[0]}-{r[1] or 'missing'}" for r in TABLE]

# Past the deadline or not, these are left alone.
LEFT_ALONE = [
    ("cold", "stopped"),
    ("cold", "stopping"),
    ("hot", "started"),
    ("assigned", "started"),
    ("destroy_queue", "started"),
    ("destroy_queue", "stopped"),
    ("stopping", "stopping"),
    ("stopping", "created"),
    ("destroyed", None),
]
LEFT_IDS = [f"{pool}-{seen or 'missing'}" for pool, seen in LEFT_ALONE]


# ---------------------------------------------------------------------------
# The table, as a pure function
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "pool, seen, action, to_state, reason, session_reason, event", TABLE, ids=TABLE_IDS
)
def test_decide_follows_the_table(
    pool, seen, action, to_state, reason, session_reason, event
):
    repair = decide(_snap(pool), _fly_for(seen), NOW)

    assert repair is not None
    assert (repair.action, repair.reason) == (action, reason)
    # Only a MOVE names its target; FINALIZE and STOP imply theirs.
    assert repair.to_state == (to_state if action == MOVE else None)
    assert dead_watcher._target(repair) == to_state
    assert (repair.session_reason, repair.event) == (session_reason, event)


@pytest.mark.parametrize("pool, seen", LEFT_ALONE, ids=LEFT_IDS)
def test_decide_leaves_these_alone(pool, seen):
    assert decide(_snap(pool), _fly_for(seen), NOW) is None


def test_missing_checks_are_not_critical():
    assert decide(_snap("hot"), {"id": "m1", "state": "started"}, NOW) is None
    assert decide(_snap("hot"), {"id": "m1", "state": "started", "checks": None}, NOW) is None


IN_FLIGHT_ROWS = [r for r in TABLE if r[0] in states.IN_FLIGHT]
IN_FLIGHT_IDS = [f"{r[0]}-{r[1] or 'missing'}" for r in IN_FLIGHT_ROWS]
STABLE_ROWS = [r for r in TABLE if r[0] not in states.IN_FLIGHT]
STABLE_IDS = [f"{r[0]}-{r[1] or 'missing'}" for r in STABLE_ROWS]


def test_the_table_covers_every_in_flight_state():
    assert {r[0] for r in IN_FLIGHT_ROWS} == states.IN_FLIGHT


@pytest.mark.parametrize("entry", IN_FLIGHT_ROWS, ids=IN_FLIGHT_IDS)
@pytest.mark.parametrize(
    "age, acts",
    [(0, False), (89, False), (89.999, False), (90, True), (None, True)],
    ids=["0s", "89s", "just-under", "90s", "null"],
)
def test_in_flight_rows_wait_for_the_deadline(entry, age, acts):
    repair = decide(_snap(entry[0], age=age), _fly_for(entry[1]), NOW)

    if acts:
        assert repair is not None and repair.action == entry[2]
    else:
        assert repair is None


@pytest.mark.parametrize("entry", STABLE_ROWS, ids=STABLE_IDS)
def test_stable_rows_are_handled_at_once(entry):
    repair = decide(_snap(entry[0], age=0), _fly_for(entry[1]), NOW)

    assert repair is not None and repair.action == entry[2]


# ---------------------------------------------------------------------------
# The table, end to end
# ---------------------------------------------------------------------------

RUNNING_SECONDS = 600


async def _seed_row(factory, pool: str) -> None:
    """m1 in ``pool``, past any deadline. A cold machine has no running time;
    the others have been running for RUNNING_SECONDS."""
    fields = dict(generation=3, state_changed_at=ago(1000))
    if pool != "cold":
        fields["hot_since"] = ago(RUNNING_SECONDS + 0.5)
    rows = [machine("m1", pool, **fields)]
    if pool == "assigned":
        rows[0].session_id = "s1"
        rows.append(session("s1", "m1"))
    await commit(factory, *rows)


@pytest.mark.parametrize(
    "pool, seen, action, to_state, reason, session_reason, event", TABLE, ids=TABLE_IDS
)
async def test_one_pass_applies_the_table(
    factory, pool, seen, action, to_state, reason, session_reason, event
):
    await _seed_row(factory, pool)
    before = await row(factory, "m1")
    listed = _fly_for(seen)
    svc = fly_service([listed] if listed else [])

    await run_once(svc, factory)

    after = await row(factory, "m1")
    assert (after.pool, after.generation, after.session_id) == (to_state, 4, None)
    assert after.state_changed_at > before.state_changed_at
    assert await transitions(factory, "m1") == [(pool, to_state, reason)]

    expected_events = [(event, "m1", None)]
    if pool == "assigned":
        ended = await session_row(factory, "s1")
        assert (ended.status, ended.release_reason) == ("lost", session_reason)
        assert ended.released_at is not None
        expected_events.insert(0, ("session_lost", "m1", "s1"))
    assert await events(factory) == expected_events

    if to_state == "destroyed":
        assert after.destroyed_at is not None
        assert after.hot_since is None
        if pool == "cold":
            assert after.cost_cents == 0
        else:
            assert RUNNING_SECONDS <= after.total_hot_seconds <= RUNNING_SECONDS + 5
            assert after.cost_cents == cost_cents(after.total_hot_seconds)
            assert after.cost_cents > 0
    else:
        assert after.destroyed_at is None
        assert after.cost_cents is None

    if action == STOP:
        svc.stop_machine.assert_awaited_once_with("m1")
    else:
        svc.stop_machine.assert_not_called()
    svc.destroy_machine.assert_not_called()


@pytest.mark.parametrize(
    "pool, seen",
    [entry for entry in LEFT_ALONE if entry[0] != "destroyed"],
    ids=[i for i in LEFT_IDS if not i.startswith("destroyed")],
)
async def test_one_pass_leaves_these_untouched(factory, pool, seen):
    await _seed_row(factory, pool)
    before = await row(factory, "m1")
    svc = fly_service([_fly_for(seen)])

    await run_once(svc, factory)

    assert await row(factory, "m1") == before
    assert await transitions(factory, "m1") == []
    assert await events(factory) == []
    svc.stop_machine.assert_not_called()
    svc.destroy_machine.assert_not_called()


@pytest.mark.parametrize("pool", sorted(states.IN_FLIGHT))
@pytest.mark.parametrize("age, acts", [(75, False), (95, True), (None, True)])
async def test_one_pass_measures_the_deadline_from_state_changed_at(
    factory, pool, age, acts
):
    """The pure tests fix the boundary; this checks the real clock and column
    reach it."""
    await commit(
        factory,
        machine("m1", pool, state_changed_at=None if age is None else ago(age)),
    )

    # Not listed on Fly: every in-flight state has an action for that.
    await run_once(fly_service([]), factory)

    assert ((await row(factory, "m1")).generation == 1) is acts


async def test_snapshot_reads_the_rows_that_are_not_destroyed(factory):
    changed = ago(30)
    await commit(
        factory,
        machine("m1", "assigned", session_id="s1", generation=7, state_changed_at=changed),
        machine("m_tombstone", "destroyed"),
    )

    snapshots, now = await take_snapshot(factory)

    assert snapshots == [MachineSnapshot("m1", "assigned", 7, changed, "s1")]
    assert abs((now - datetime.utcnow()).total_seconds()) < 5


# ---------------------------------------------------------------------------
# Claim before acting
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("pool", ["cold", "stopping"])
async def test_the_stop_is_sent_after_the_claim_is_committed(factory, pool):
    await _seed_row(factory, pool)
    seen = []
    svc = fly_service([fly("m1", "started")])

    async def stop(machine_id):
        # A connection of its own: only committed data is visible to it.
        stored = await row(factory, machine_id)
        seen.append((stored.pool, stored.generation))

    svc.stop_machine = AsyncMock(side_effect=stop)

    await run_once(svc, factory)

    assert seen == [("stopping", 4)]


@pytest.mark.parametrize("pool", ["cold", "stopping"])
async def test_a_failed_stop_leaves_the_row_stopping(factory, pool):
    await _seed_row(factory, pool)
    svc = fly_service([fly("m1", "started")])
    svc.stop_machine = AsyncMock(side_effect=Exception("Fly API 500"))

    await run_once(svc, factory)

    after = await row(factory, "m1")
    assert (after.pool, after.generation) == ("stopping", 4)
    assert [t[1] for t in await transitions(factory, "m1")] == ["stopping"]
    svc.stop_machine.assert_awaited_once_with("m1")
    svc.destroy_machine.assert_not_called()


async def test_a_failed_stop_is_not_an_error_of_the_repair(factory):
    """The claim is committed, so the repair applied; the failure is only
    logged."""
    await commit(factory, machine("m1", "cold"))
    svc = fly_service()
    svc.stop_machine = AsyncMock(side_effect=Exception("Fly API 500"))
    snapshot = MachineSnapshot("m1", "cold", 0, None, None)

    assert await apply_repair(factory, svc, snapshot, Repair(STOP, "billing_leak")) is True

    assert (await row(factory, "m1")).pool == "stopping"


async def test_a_resent_stop_waits_another_full_deadline(factory):
    await _seed_row(factory, "stopping")
    svc = fly_service([fly("m1", "started")])

    await run_once(svc, factory)
    await run_once(svc, factory)

    svc.stop_machine.assert_awaited_once_with("m1")
    after = await row(factory, "m1")
    assert after.generation == 4
    assert abs((datetime.utcnow() - after.state_changed_at).total_seconds()) < 5


MOVED_ON = {
    # The same state again, but not the same visit to it.
    "left-and-came-back": dict(generation=5),
    # A change of state alone.
    "other-state": dict(pool="starting"),
}


@pytest.mark.parametrize("change", sorted(MOVED_ON))
@pytest.mark.parametrize(
    "repair",
    [
        Repair(STOP, "billing_leak", event="billing_leak_stopped"),
        Repair(MOVE, "gone", to_state="destroy_queue", event="machine_unhealthy"),
        Repair(FINALIZE, "gone", event="machine_lost"),
    ],
    ids=["stop", "move", "finalize"],
)
async def test_a_stale_snapshot_writes_nothing_and_calls_nothing(factory, repair, change):
    await commit(factory, machine("m1", "cold", generation=3))
    snapshot = MachineSnapshot("m1", "cold", 3, None, None)
    async with factory() as db:
        await db.execute(update(Machine).values(**MOVED_ON[change]))
        await db.commit()
    before = await row(factory, "m1")
    svc = fly_service()

    applied = await apply_repair(factory, svc, snapshot, repair)

    assert applied is False
    assert await row(factory, "m1") == before
    assert await transitions(factory, "m1") == []
    assert await events(factory) == []
    assert svc.method_calls == []


async def test_a_pass_skips_a_machine_that_moved_on_after_the_snapshot(
    factory, monkeypatch
):
    await commit(factory, machine("m1", "cold"))
    svc = fly_service([fly("m1", "started")])

    async def list_then_claim():
        async with factory() as db:
            await db.execute(update(Machine).values(pool="starting", generation=1))
            await db.commit()
        return [fly("m1", "started")]

    svc.list_machines = AsyncMock(side_effect=list_then_claim)

    await run_once(svc, factory)

    after = await row(factory, "m1")
    assert (after.pool, after.generation) == ("starting", 1)
    svc.stop_machine.assert_not_called()


# ---------------------------------------------------------------------------
# The assigned machine's session
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "status, bound_to, ends_as",
    [
        ("live", "m1", "lost"),
        ("released", "m1", "released"),
        ("pending", "m1", "pending"),
        ("live", "m_other", "live"),
    ],
    ids=["ours", "already-released", "pending", "bound-elsewhere"],
)
async def test_only_the_bound_live_session_is_lost(factory, status, bound_to, ends_as):
    await commit(
        factory,
        machine("m1", "assigned", session_id="s1"),
        session("s1", bound_to, status),
        # Live and on this machine, but not the one it is linked to.
        session("s_unlinked", "m1"),
    )

    await run_once(fly_service([fly("m1", "stopped")]), factory)

    after = await row(factory, "m1")
    # The link is cleared whenever the machine moved.
    assert (after.pool, after.session_id) == ("cold", None)
    assert (await session_row(factory, "s1")).status == ends_as
    assert (await session_row(factory, "s_unlinked")).status == "live"
    lost = [e for e in await events(factory) if e[0] == "session_lost"]
    assert lost == ([("session_lost", "m1", "s1")] if ends_as == "lost" else [])


async def test_a_refused_move_leaves_the_session_live(factory):
    await commit(
        factory,
        machine("m1", "assigned", session_id="s1", generation=4),
        session("s1", "m1"),
    )
    stale = MachineSnapshot("m1", "assigned", 3, None, "s1")

    applied = await apply_repair(
        factory, fly_service(), stale, decide(stale, None, datetime.utcnow())
    )

    assert applied is False
    assert (await session_row(factory, "s1")).status == "live"
    assert (await row(factory, "m1")).session_id == "s1"
    assert await events(factory) == []


async def test_any_repair_clears_a_leftover_session_link(factory):
    await commit(factory, machine("m1", "hot", session_id="s_old"))

    await run_once(fly_service([fly("m1", "stopped")]), factory)

    assert (await row(factory, "m1")).session_id is None


# ---------------------------------------------------------------------------
# One transaction per repair
# ---------------------------------------------------------------------------


async def test_one_failing_repair_does_not_undo_or_stop_the_others(
    factory, monkeypatch
):
    await commit(
        factory,
        machine("m1", "hot"),
        machine("m2", "assigned", session_id="s2"),
        session("s2", "m2"),
        machine("m3", "hot"),
    )
    real = dead_watcher.record_pool_event

    async def fail_for_m2(db, event_type, machine_id=None, **kwargs):
        # The last write of m2's repair, after the move and the session.
        if machine_id == "m2" and event_type == "machine_unexpected_state":
            raise RuntimeError("disk full")
        await real(db, event_type=event_type, machine_id=machine_id, **kwargs)

    monkeypatch.setattr(dead_watcher, "record_pool_event", fail_for_m2)

    await run_once(
        fly_service([fly(m, "stopped") for m in ("m1", "m2", "m3")]), factory
    )

    assert (await row(factory, "m1")).pool == "cold"
    assert (await row(factory, "m3")).pool == "cold"
    # Move, session and events are one transaction: all or nothing.
    failed = await row(factory, "m2")
    assert (failed.pool, failed.session_id, failed.generation) == ("assigned", "s2", 0)
    assert (await session_row(factory, "s2")).status == "live"
    assert [e[1] for e in await events(factory)] == ["m1", "m3"]


async def test_a_failed_list_changes_nothing(factory):
    await commit(factory, machine("m1", "hot"), machine("m2", "destroying"))
    before = [await row(factory, "m1"), await row(factory, "m2")]
    svc = fly_service()
    svc.list_machines = AsyncMock(side_effect=Exception("Fly API 503"))

    await run_once(svc, factory)

    assert [await row(factory, "m1"), await row(factory, "m2")] == before
    assert await events(factory) == []
    svc.stop_machine.assert_not_called()
    svc.destroy_machine.assert_not_called()


class _BreakLoop(BaseException):
    pass


async def test_the_loop_runs_passes_with_the_factory_it_is_given(factory, monkeypatch):
    await commit(factory, machine("m1", "hot"))
    sleeps = []

    async def sleep(seconds):
        sleeps.append(seconds)
        raise _BreakLoop

    monkeypatch.setattr(dead_watcher, "asyncio", SimpleNamespace(sleep=sleep))

    with pytest.raises(_BreakLoop):
        await dead_watcher.dead_watcher_loop(fly_service([]), factory)

    assert sleeps == [dead_watcher.INTERVAL_SECONDS]
    assert (await row(factory, "m1")).pool == "destroyed"


# ---------------------------------------------------------------------------
# Orphans
# ---------------------------------------------------------------------------


def _stamp(seconds_ago: float, suffix: str | None = None) -> str:
    stamp = datetime.now(timezone.utc) - timedelta(seconds=seconds_ago)
    if suffix is None:
        return stamp.isoformat()
    return stamp.replace(tzinfo=None).isoformat() + suffix


@pytest.mark.parametrize(
    "overrides, destroyed",
    [
        (dict(created_at=_stamp(300)), True),
        (dict(created_at=_stamp(61, "Z")), True),
        (dict(created_at=_stamp(30)), False),
        (dict(name="redis-cache"), False),
        (dict(name=None), False),
        (dict(created_at=None), False),
        (dict(created_at=""), False),
        (dict(created_at="yesterday"), False),
        (dict(created_at=1700000000), False),
        (dict(created_at=_stamp(300, "")), False),
    ],
    ids=[
        "old",
        "just-past-grace-z",
        "within-grace",
        "other-name",
        "no-name",
        "no-created-at",
        "empty-created-at",
        "unparseable",
        "not-a-string",
        "no-offset",
    ],
)
async def test_which_unknown_fly_machines_are_orphans(factory, overrides, destroyed):
    svc = fly_service([fly("orphan", "started", **overrides)])

    await run_once(svc, factory)

    if destroyed:
        svc.destroy_machine.assert_awaited_once_with("orphan")
    else:
        svc.destroy_machine.assert_not_called()


async def test_a_row_inserted_after_the_snapshot_protects_the_machine(factory):
    svc = fly_service()

    async def list_then_insert():
        await commit(factory, machine("m_new", "cold"))
        return [fly("m_new", "stopped")]

    svc.list_machines = AsyncMock(side_effect=list_then_insert)

    await run_once(svc, factory)

    svc.destroy_machine.assert_not_called()


async def test_a_destroyed_row_does_not_protect_a_machine_still_on_fly(factory):
    await commit(factory, machine("m_tombstone", "destroyed"))
    svc = fly_service([fly("m_tombstone", "started")])

    await run_once(svc, factory)

    svc.destroy_machine.assert_awaited_once_with("m_tombstone")


async def test_ids_in_the_snapshot_are_never_orphans(factory):
    svc = fly_service()

    done = await destroy_orphans(factory, svc, [fly("m1", "started")], {"m1"})

    assert done == []
    svc.destroy_machine.assert_not_called()


async def test_a_failed_orphan_delete_does_not_stop_the_pass(factory):
    await commit(factory, machine("m1", "hot"))
    svc = fly_service([fly("o1", "started"), fly("o2", "started")])
    svc.destroy_machine = AsyncMock(side_effect=[Exception("Fly API 500"), None])

    await run_once(svc, factory)

    assert [c.args for c in svc.destroy_machine.await_args_list] == [("o1",), ("o2",)]
    assert (await row(factory, "m1")).pool == "destroyed"
