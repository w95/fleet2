"""The dead watcher: the reconcile table, the deadline, claim before act, one
transaction per repair, and orphans.

Concurrency against real Postgres is in tests/pg/test_reconciliation.py.
"""

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from sqlalchemy import select, update

from app.config import settings
from app.db import operations as ops
from app.db import states
from app.db.models import Machine, MachineStateTransition
from app.services.machine_service import FlyResponseError, ReadinessUnknown
from app.workers import dead_watcher, phases
from app.workers.dead_watcher import (
    FINALIZE,
    MOVE,
    STOP,
    MachineSnapshot,
    Repair,
    apply_repair,
    decide,
    nominated,
    orphan_candidate,
    adopt_orphan,
    adopt_if_confirmed,
    run_once,
    take_snapshot,
)
from app.workers.destroy_processor import process_one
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
from tests.leader_support import AlwaysLeads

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
    if pool == "stopping":
        fields["stopping_since"] = NOW - timedelta(seconds=100)
    fields.update(overrides)
    return MachineSnapshot(**fields)


def _fly_for(seen: str | None) -> dict | None:
    """``None`` is not listed; "critical" is started with a failing check."""
    if seen is None:
        return None
    if seen == "critical":
        # No events: these table tests time the grace from the row
        # (``_snap``'s age), Fly's own start being tested below.
        return fly("m1", "started", critical=True, started_ago=None)
    return fly("m1", seen)


# (database state, Fly) -> action, new state, transition reason, session
# reason, event
GONE = "missing_from_fly_api"
TABLE = [
    ("provisioning", "started", MOVE, "destroy_queue", "provisioning_timeout", "machine_lost", "machine_state_reconciled"),
    ("provisioning", "stopped", MOVE, "destroy_queue", "provisioning_timeout", "machine_lost", "machine_state_reconciled"),
    ("provisioning", None, MOVE, "destroy_queue", "provisioning_timeout", "machine_lost", "machine_state_reconciled"),
    ("starting", "started", MOVE, "hot", "dead_watcher_reconcile", "machine_lost", "machine_state_reconciled"),
    ("starting", "critical", MOVE, "destroy_queue", "start_unhealthy", "machine_lost", "machine_unhealthy"),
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
    ("destroying", None, FINALIZE, "destroyed", "confirmed_destroyed", "machine_destroyed", "machine_destroyed"),
    ("destroying", "destroyed", FINALIZE, "destroyed", "confirmed_destroyed", "machine_destroyed", "machine_destroyed"),
    ("destroy_queue", None, FINALIZE, "destroyed", "confirmed_destroyed", "machine_destroyed", "machine_destroyed"),
    ("destroy_queue", "destroyed", FINALIZE, "destroyed", "confirmed_destroyed", "machine_destroyed", "machine_destroyed"),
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


# Written out, not taken from states.IN_FLIGHT: a state dropped from that set
# must fail here.
IN_FLIGHT = {"provisioning", "starting", "stopping", "destroying"}
IN_FLIGHT_ROWS = [r for r in TABLE if r[0] in IN_FLIGHT]
IN_FLIGHT_IDS = [f"{r[0]}-{r[1] or 'missing'}" for r in IN_FLIGHT_ROWS]
STABLE_ROWS = [r for r in TABLE if r[0] not in IN_FLIGHT]
STABLE_IDS = [f"{r[0]}-{r[1] or 'missing'}" for r in STABLE_ROWS]


def test_the_table_covers_every_in_flight_state():
    assert {r[0] for r in IN_FLIGHT_ROWS} == IN_FLIGHT == states.IN_FLIGHT


# Written out: starting waits for the browser's boot as well as the start.
DEADLINES = {"provisioning": 90, "starting": 150, "stopping": 90, "destroying": 90}


def test_each_in_flight_state_has_its_deadline():
    assert {pool: phases.deadline_for(pool) for pool in IN_FLIGHT} == DEADLINES


@pytest.mark.parametrize("entry", IN_FLIGHT_ROWS, ids=IN_FLIGHT_IDS)
@pytest.mark.parametrize(
    "before, acts",
    [("zero", False), (1, False), (0.001, False), (0, True), (None, True)],
    ids=["0s", "1s-before", "just-under", "at-deadline", "null"],
)
def test_in_flight_rows_wait_for_the_deadline(entry, before, acts):
    """``before``: seconds before the state's deadline (None: a null
    timestamp; "zero": a row that changed just now)."""
    deadline = DEADLINES[entry[0]]
    age = None if before is None else 0 if before == "zero" else deadline - before
    repair = decide(_snap(entry[0], age=age), _fly_for(entry[1]), NOW)

    if acts:
        assert repair is not None and repair.action == entry[2]
    else:
        assert repair is None


# A critical check on hot or assigned waits for the boot grace (below).
AT_ONCE_ROWS = [r for r in STABLE_ROWS if r[1] != "critical"]
AT_ONCE_IDS = [f"{r[0]}-{r[1] or 'missing'}" for r in AT_ONCE_ROWS]


@pytest.mark.parametrize("entry", AT_ONCE_ROWS, ids=AT_ONCE_IDS)
def test_stable_rows_are_handled_at_once(entry):
    repair = decide(_snap(entry[0], age=0), _fly_for(entry[1]), NOW)

    assert repair is not None and repair.action == entry[2]


# ---------------------------------------------------------------------------
# The boot grace: a critical check on a machine that has just started
# ---------------------------------------------------------------------------


def test_the_boot_grace_covers_the_boot_and_one_check_evaluation():
    # The health wait (twice the 25-30s boot seen on real Fly), then Fly's
    # check interval and timeout: the check may read critical until its next
    # evaluation after the browser answers.
    assert dead_watcher.BOOT_GRACE_SECONDS == phases.BOOT_GRACE_SECONDS == 60 + 10 + 5 == 75
    assert dead_watcher.BOOT_GRACE_SECONDS >= phases.BROWSER_HEALTH_SECONDS + 10


@pytest.mark.parametrize("pool", ["hot", "assigned"])
@pytest.mark.parametrize(
    "age, acts",
    [(0, False), (5, False), (74.999, False), (75, True), (600, True), (None, True)],
    ids=["0s", "5s", "just-inside", "at-grace", "long-after", "null"],
)
def test_a_critical_check_counts_only_after_the_boot_grace(pool, age, acts):
    repair = decide(_snap(pool, age=age), _fly_for("critical"), NOW)

    if acts:
        assert repair is not None
        assert (repair.action, repair.to_state, repair.reason) == (
            MOVE, "destroy_queue", "health_check_failed"
        )
    else:
        assert repair is None


@pytest.mark.parametrize("pool", ["hot", "assigned"])
def test_the_boot_grace_does_not_delay_a_machine_gone_or_stopped(pool):
    # Only the health check waits: what Fly reports about the machine itself
    # is acted on at once, as before.
    for seen in (None, "destroyed", "stopped", "stopping"):
        assert decide(_snap(pool, age=0), _fly_for(seen), NOW) is not None


async def test_a_session_just_assigned_by_a_cold_start_survives_its_booting_check(factory):
    """Seen on the first deploy to real Fly:

        00:21:36 cold -> starting (session_cold_start)
        00:21:37 starting -> assigned (session_claim)
        00:21:37 assigned -> destroy_queue (health_check_failed)

    and the session ended lost, health_check_failed, at its creation time.
    A pass that reads the check critical a second after the assignment
    changes nothing; once the grace has passed, the same answer ends it."""
    await commit(
        factory,
        machine("m1", "assigned", session_id="s1", generation=4, state_changed_at=ago(1)),
        session("s1", "m1"),
    )
    # Fly started the machine two seconds ago.
    svc = fly_service([fly("m1", "started", critical=True, started_ago=2)])

    await run_once(svc, factory)

    assert (await row(factory, "m1")).pool == "assigned"
    assert (await session_row(factory, "s1")).status == "live"
    assert await transitions(factory, "m1") == []

    # Fly's last start now past the grace, and the check still critical.
    svc = fly_service([fly("m1", "started", critical=True, started_ago=76)])
    await run_once(svc, factory)

    assert (await row(factory, "m1")).pool == "destroy_queue"
    s1 = await session_row(factory, "s1")
    assert (s1.status, s1.release_reason) == ("lost", "health_check_failed")


async def test_a_machine_just_warmed_survives_its_booting_check(factory):
    """The other half of the deploy's evidence: hot, then destroy_queue five
    seconds later. Inside the grace the pass leaves it hot."""
    await commit(factory, machine("m1", "hot", generation=2, state_changed_at=ago(5)))
    svc = fly_service([fly("m1", "started", critical=True, started_ago=5)])

    await run_once(svc, factory)

    assert (await row(factory, "m1")).pool == "hot"
    svc.find_machine.assert_not_called()  # not even nominated


# ---------------------------------------------------------------------------
# The grace is timed from Fly's last start, not from the row
# ---------------------------------------------------------------------------


def _started(seconds_before_now: float | None, *, critical: bool = True) -> dict:
    """A read whose last start was ``seconds_before_now`` before ``NOW``
    (None: no events), its check critical."""
    if seconds_before_now is None:
        return fly("m1", "started", critical=critical, started_ago=None)
    started = (NOW.replace(tzinfo=timezone.utc) - timedelta(seconds=seconds_before_now)).timestamp()
    entry = fly("m1", "started", critical=critical, started_ago=None)
    entry["events"] = [{"type": "start", "status": "started", "timestamp": int(started * 1000)}]
    return entry


@pytest.mark.parametrize("pool", ["hot", "assigned"])
def test_an_assignment_does_not_give_a_long_running_machine_a_fresh_grace(pool):
    """Hot for an hour, then claimed by a session: the row changed a second
    ago, but Fly last started the machine an hour ago. A critical check
    counts at once: the session is not left on a dead browser."""
    repair = decide(_snap(pool, age=1), _started(3600), NOW)

    assert repair is not None and repair.reason == "health_check_failed"


@pytest.mark.parametrize("pool", ["hot", "assigned"])
@pytest.mark.parametrize(
    "started, acts",
    [(0, False), (74.9, False), (75, True), (3600, True)],
    ids=["just-started", "just-inside", "at-grace", "long-ago"],
)
def test_the_grace_counts_from_flys_last_start(pool, started, acts):
    # The row is old either way: only Fly's start decides.
    repair = decide(_snap(pool, age=10_000), _started(started), NOW)

    assert (repair is not None) is acts


@pytest.mark.parametrize("pool", ["hot", "assigned"])
def test_without_events_the_grace_falls_back_to_the_row(pool):
    assert decide(_snap(pool, age=10), _started(None), NOW) is None
    assert decide(_snap(pool, age=80), _started(None), NOW) is not None


def test_a_starting_row_is_queued_unhealthy_only_past_the_grace_from_flys_start():
    """Past its deadline, started, check critical: ``start_unhealthy`` only
    when Fly's last start is older than the grace; a start Fly carried out
    only just is left for the next pass, its check may still lag."""
    old_row = _snap("starting", age=1000)

    assert decide(old_row, _started(10), NOW) is None
    repair = decide(old_row, _started(200), NOW)
    assert repair is not None and repair.reason == "start_unhealthy"
    # Passing: hot, whatever the start's age.
    passing = decide(old_row, _started(10, critical=False), NOW)
    assert passing is not None and passing.to_state == "hot"


@pytest.mark.parametrize("pool", ["hot", "assigned"])
def test_a_listed_critical_machine_without_events_is_read_by_id(pool):
    """The list may leave events out; a row whose own age is inside the
    grace is still read by ID, so Fly's last start decides."""
    listed = fly("m1", "started", critical=True, started_ago=None)

    assert nominated(_snap(pool, age=1), listed, NOW)
    assert decide(_snap(pool, age=1), listed, NOW) is None


# ---------------------------------------------------------------------------
# The table, end to end
# ---------------------------------------------------------------------------

RUNNING_SECONDS = 600


async def _seed_row(factory, pool: str) -> None:
    """m1 in ``pool``, past any deadline. A cold machine has no running time;
    the others have been running for RUNNING_SECONDS."""
    # Past the deadline; a stopping row is still under the stopping limit.
    fields = dict(generation=3, state_changed_at=ago(100 if pool == "stopping" else 1000))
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


@pytest.mark.parametrize("pool", sorted(IN_FLIGHT))
@pytest.mark.parametrize("before, acts", [(15, False), (-5, True), (None, True)])
async def test_one_pass_measures_the_deadline_from_state_changed_at(
    factory, pool, before, acts
):
    """The pure tests fix the boundary; this checks the real clock and column
    reach it. ``before``: seconds before the state's deadline."""
    age = None if before is None else DEADLINES[pool] - before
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
    rows = [
        machine("m1", "assigned", session_id="s1"),
        session("s1", bound_to, status),
        # Live and on this machine, but not the one it is linked to: the
        # repair leaves it alone; the sweep of unbound sessions ends it.
        session("s_unlinked", "m1"),
    ]
    listed = [fly("m1", "stopped")]
    if bound_to != "m1":
        # s1 is exactly bound to another assigned machine, so neither the
        # sweep nor m1's repair may end it.
        rows.append(machine("m_other", "assigned", session_id="s1"))
        listed.append(fly("m_other", "started"))
    await commit(factory, *rows)

    await run_once(fly_service(listed), factory)

    after = await row(factory, "m1")
    # The link is cleared whenever the machine moved.
    assert (after.pool, after.session_id) == ("cold", None)
    assert (await session_row(factory, "s1")).status == ends_as
    unlinked = await session_row(factory, "s_unlinked")
    assert (unlinked.status, unlinked.release_reason) == ("lost", "unbound")
    lost = [e for e in await events(factory) if e[0] == "session_lost"]
    # The sweep runs first; only a session the repair ends is lost with m1's s1.
    assert lost == [("session_lost", "m1", "s_unlinked")] + (
        [("session_lost", "m1", "s1")] if ends_as == "lost" else []
    )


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
    # Repairs run concurrently, so in either order.
    assert sorted(e[1] for e in await events(factory)) == ["m1", "m3"]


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
        await dead_watcher.dead_watcher_loop(fly_service([]), factory, leadership=AlwaysLeads())

    assert sleeps == [dead_watcher.INTERVAL_SECONDS]
    assert (await row(factory, "m1")).pool == "destroyed"


# ---------------------------------------------------------------------------
# The list only nominates: a read by ID decides
# ---------------------------------------------------------------------------

# One healthy machine of each kind a bad list could harm, and what a read by
# ID says about it.
HEALTHY = [
    fly("m_assigned", "started"),
    fly("m_hot", "started"),
    fly("m_cold", "stopped"),
    # Past its deadline and still on the way down.
    fly("m_stopping", "stopping"),
]


async def _seed_healthy(factory) -> list:
    await commit(
        factory,
        machine("m_assigned", "assigned", session_id="s1"),
        session("s1", "m_assigned"),
        machine("m_hot", "hot"),
        machine("m_cold", "cold"),
        machine("m_stopping", "stopping", state_changed_at=ago(100)),
    )
    return await _everything(factory)


async def _everything(factory) -> list:
    async with factory() as db:
        machines = (await db.execute(select(Machine.__table__).order_by("id"))).all()
    return [*machines, await session_row(factory, "s1"), await events(factory)]


def _assert_no_mutation(svc) -> None:
    svc.stop_machine.assert_not_called()
    svc.destroy_machine.assert_not_called()


@pytest.mark.parametrize(
    "listed", [[], [HEALTHY[1]]], ids=["empty-list", "partial-list"]
)
async def test_a_bad_list_followed_by_a_good_one_changes_nothing(factory, listed):
    before = await _seed_healthy(factory)

    svc = fly_service(listed, actual=HEALTHY)
    await run_once(svc, factory)

    omitted = {m["id"] for m in HEALTHY} - {m["id"] for m in listed}
    assert {c.args[0] for c in svc.find_machine.await_args_list} == omitted
    assert await _everything(factory) == before
    _assert_no_mutation(svc)

    svc = fly_service(HEALTHY)
    await run_once(svc, factory)

    assert await _everything(factory) == before
    _assert_no_mutation(svc)


async def test_healthy_machines_are_not_read_by_id(factory):
    await _seed_healthy(factory)
    await commit(factory, machine("m_new_start", "starting", state_changed_at=ago(10)))
    svc = fly_service(HEALTHY)

    await run_once(svc, factory)

    svc.find_machine.assert_not_called()


async def test_a_stale_stopped_does_not_make_a_running_machine_cold(factory):
    await _seed_row(factory, "stopping")
    svc = fly_service([fly("m1", "stopped")], actual=[fly("m1", "started")])

    await run_once(svc, factory)

    after = await row(factory, "m1")
    assert (after.pool, after.generation) == ("stopping", 4)
    assert await transitions(factory, "m1") == [("stopping", "stopping", "retry_stop")]
    svc.stop_machine.assert_awaited_once_with("m1")


@pytest.mark.parametrize("pool", ["hot", "assigned"])
async def test_a_stale_critical_check_changes_nothing(factory, pool):
    await _seed_row(factory, pool)
    before = await row(factory, "m1")
    svc = fly_service(
        [fly("m1", "started", critical=True)], actual=[fly("m1", "started")]
    )

    await run_once(svc, factory)

    svc.find_machine.assert_awaited_once_with("m1")
    assert await row(factory, "m1") == before
    assert await events(factory) == []


async def test_the_fresh_answer_chooses_the_repair(factory):
    """Listed stopped (cold would follow), read as 404: it is gone."""
    await _seed_row(factory, "hot")

    await run_once(fly_service([fly("m1", "stopped")], actual=[]), factory)

    assert await transitions(factory, "m1") == [
        ("hot", "destroyed", "missing_from_fly_api")
    ]


async def test_a_failed_read_skips_only_that_machine(factory):
    await commit(factory, machine("m1", "hot"), machine("m2", "hot"))
    before = await row(factory, "m1")
    svc = fly_service([])

    async def find(machine_id):
        if machine_id == "m1":
            raise RuntimeError("Fly API 500")
        return None

    svc.find_machine = AsyncMock(side_effect=find)

    await run_once(svc, factory)

    assert await row(factory, "m1") == before
    assert (await row(factory, "m2")).pool == "destroyed"
    assert [e[1] for e in await events(factory)] == ["m2"]


@pytest.mark.parametrize("pool", ["destroy_queue", "destroying"])
async def test_finalising_a_linked_machine_ends_its_session(
    factory, pool, monkeypatch
):
    # The sweep of unbound sessions would end s1 first (its machine is not
    # assigned); this test is about the repair's own ending of it.
    monkeypatch.setattr(dead_watcher, "sweep_unbound_sessions", AsyncMock(return_value=[]))
    await commit(
        factory,
        machine("m1", pool, session_id="s1", state_changed_at=ago(100)),
        session("s1", "m1"),
    )

    await run_once(fly_service([]), factory)

    after = await row(factory, "m1")
    assert (after.pool, after.session_id) == ("destroyed", None)
    ended = await session_row(factory, "s1")
    assert (ended.status, ended.release_reason) == ("lost", "machine_destroyed")


@pytest.mark.parametrize("pool", ["destroy_queue", "destroying"])
async def test_the_sweep_ends_a_live_session_on_a_machine_that_is_not_assigned(
    factory, pool
):
    """Without the repair's own ending, a pass still ends it: lost/unbound."""
    await commit(
        factory,
        machine("m1", pool, session_id="s1", state_changed_at=ago(100)),
        session("s1", "m1"),
    )

    await dead_watcher.sweep_unbound_sessions(factory)

    ended = await session_row(factory, "s1")
    assert (ended.status, ended.release_reason) == ("lost", "unbound")
    assert (await row(factory, "m1")).pool == pool


async def test_a_fresh_provisioning_row_is_left_alone(factory):
    await commit(factory, machine("m1", "provisioning", state_changed_at=ago(10)))
    before = await row(factory, "m1")

    await run_once(fly_service([fly("m1", "started")]), factory)

    assert await row(factory, "m1") == before


# ---------------------------------------------------------------------------
# A claim lost before the Fly call sends nothing
# ---------------------------------------------------------------------------

TAKEOVERS = {
    "other-state-same-generation": dict(pool="destroy_queue"),
    "same-state-other-generation": dict(generation=9),
    "both": dict(pool="cold", generation=9),
}


@pytest.mark.parametrize("takeover", sorted(TAKEOVERS))
async def test_a_claim_taken_over_before_the_stop_sends_nothing(
    factory, monkeypatch, takeover
):
    await commit(factory, machine("m1", "cold"))
    real = phases.read_claim
    seen = []

    async def take_over_then_read(db, machine_id):
        async with factory() as other:
            # The claim is committed by the time it is re-checked.
            seen.append(await ops.read_machine_state(other, machine_id))
            await other.execute(update(Machine).values(**TAKEOVERS[takeover]))
            await other.commit()
        return await real(db, machine_id)

    monkeypatch.setattr(phases, "read_claim", take_over_then_read)
    svc = fly_service()
    snapshot = MachineSnapshot("m1", "cold", 0, None, None)

    applied = await apply_repair(factory, svc, snapshot, Repair(STOP, "billing_leak"))

    assert applied is True
    assert seen == [("stopping", 1)]
    svc.stop_machine.assert_not_called()
    after = await row(factory, "m1")
    expected = {"pool": "stopping", "generation": 1, **TAKEOVERS[takeover]}
    assert (after.pool, after.generation) == (expected["pool"], expected["generation"])


@pytest.mark.parametrize("hangs", ["the-call", "the-re-check"])
async def test_the_fly_phase_gives_up_after_its_time_limit(
    factory, monkeypatch, hangs
):
    await commit(factory, machine("m1", "cold"))
    monkeypatch.setattr(phases, "FLY_PHASE_SECONDS", 0.1)
    never = asyncio.Event()
    abandoned = []

    async def hang(*args):
        try:
            await never.wait()
        finally:
            abandoned.append(True)

    svc = fly_service()
    if hangs == "the-call":
        svc.stop_machine = AsyncMock(side_effect=hang)
    else:
        monkeypatch.setattr(phases, "claim_time_left", hang)
    snapshot = MachineSnapshot("m1", "cold", 0, None, None)

    applied = await asyncio.wait_for(
        apply_repair(factory, svc, snapshot, Repair(STOP, "billing_leak")), 5
    )

    assert applied is True
    assert abandoned == [True]
    assert (await row(factory, "m1")).pool == "stopping"
    if hangs == "the-re-check":
        svc.stop_machine.assert_not_called()


def test_the_fly_phase_limit_is_well_inside_the_deadline():
    assert phases.FLY_PHASE_SECONDS == 30
    assert phases.FLY_PHASE_SECONDS * 2 <= phases.DEADLINE_SECONDS == 90
    assert phases.DEADLINE_SECONDS <= phases.STARTING_DEADLINE_SECONDS == 150


# ---------------------------------------------------------------------------
# stopping is bounded in total
# ---------------------------------------------------------------------------


def _stopping(since_age: float | None, changed_age: float | None = 100):
    return _snap(
        "stopping",
        age=changed_age,
        stopping_since=None if since_age is None else NOW - timedelta(seconds=since_age),
    )


@pytest.mark.parametrize("seen", ["started", "stopping", "created"])
@pytest.mark.parametrize("since", [600, 5000])
def test_stopping_too_long_is_queued_for_destroy(seen, since):
    repair = decide(_stopping(since), _fly_for(seen), NOW)

    assert (repair.action, repair.to_state) == (MOVE, "destroy_queue")
    assert (repair.reason, repair.event) == ("stop_timeout", "machine_stop_timed_out")


@pytest.mark.parametrize("seen", ["started", "stopping", "created"])
def test_stopping_under_the_limit_is_retried_or_left(seen):
    repair = decide(_stopping(599), _fly_for(seen), NOW)

    if seen == "started":
        assert repair.action == STOP
    else:
        assert repair is None


@pytest.mark.parametrize(
    "seen, to_state", [("stopped", "cold"), (None, "destroyed"), ("destroyed", "destroyed")]
)
def test_the_limit_does_not_override_a_known_outcome(seen, to_state):
    repair = decide(_stopping(5000), _fly_for(seen), NOW)

    assert dead_watcher._target(repair) == to_state


def test_the_limit_waits_for_the_deadline():
    assert decide(_stopping(5000, changed_age=10), _fly_for("started"), NOW) is None


@pytest.mark.parametrize(
    "changed_age, too_long", [(599, False), (600, True), (None, True)]
)
def test_without_a_log_entry_the_last_change_counts(changed_age, too_long):
    repair = decide(_stopping(None, changed_age), _fly_for("started"), NOW)

    assert repair.action == (MOVE if too_long else STOP)


def _logged(machine_id: str, from_state: str, to_state: str, at: datetime):
    return MachineStateTransition(
        machine_id=machine_id, from_state=from_state, to_state=to_state, created_at=at
    )


async def test_stopping_since_is_the_latest_entry_not_a_retry(factory):
    old, entry = ago(5000), ago(200)
    await commit(
        factory,
        machine("m1", "stopping"),
        machine("m2", "stopping"),
        machine("m_unlogged", "stopping"),
        machine("m_hot", "hot"),
    )
    await commit(
        factory,
        _logged("m1", "hot", "stopping", old),
        _logged("m1", "stopping", "cold", ago(4000)),
        _logged("m1", "cold", "stopping", entry),
        _logged("m1", "stopping", "stopping", ago(100)),
        _logged("m2", "assigned", "stopping", old),
        _logged("m_hot", "hot", "stopping", old),
    )

    async with factory() as db:
        found = await ops.stopping_since(db, ["m1", "m2", "m_unlogged"])
        assert await ops.stopping_since(db, []) == {}
    snapshots, _ = await take_snapshot(factory)

    assert found == {"m1": entry, "m2": old}
    assert {s.id: s.stopping_since for s in snapshots} == {
        "m1": entry,
        "m2": old,
        "m_unlogged": None,
        "m_hot": None,
    }


@pytest.mark.parametrize("entered, queued", [(650, True), (500, False)])
async def test_the_total_is_measured_from_the_entry_across_retries(
    factory, entered, queued
):
    await commit(factory, machine("m1", "stopping", state_changed_at=ago(120)))
    await commit(
        factory,
        _logged("m1", "cold", "stopping", ago(entered)),
        _logged("m1", "stopping", "stopping", ago(300)),
        _logged("m1", "stopping", "stopping", ago(120)),
    )
    svc = fly_service([fly("m1", "started")])
    svc.stop_machine = AsyncMock(side_effect=Exception("Fly API 500"))

    await run_once(svc, factory)

    assert (await row(factory, "m1")).pool == (
        "destroy_queue" if queued else "stopping"
    )
    assert svc.stop_machine.await_count == (0 if queued else 1)


async def _age_everything(factory, seconds: float) -> None:
    """As if ``seconds`` had passed."""
    async with factory() as db:
        for t in (await db.execute(select(MachineStateTransition))).scalars():
            t.created_at -= timedelta(seconds=seconds)
        for m in (await db.execute(select(Machine))).scalars():
            m.state_changed_at -= timedelta(seconds=seconds)
        await db.commit()


async def test_a_stop_that_keeps_failing_ends_in_the_destroy_queue(factory):
    await commit(factory, machine("m1", "cold"))
    svc = fly_service([fly("m1", "started")])
    svc.stop_machine = AsyncMock(side_effect=Exception("Fly API 500"))
    await run_once(svc, factory)  # claims cold -> stopping

    pools = []
    for _ in range(6):
        await _age_everything(factory, 100)
        await run_once(svc, factory)
        pools.append((await row(factory, "m1")).pool)

    assert pools == ["stopping"] * 5 + ["destroy_queue"]
    assert svc.stop_machine.await_count == 6  # the first, then five retries
    assert (await transitions(factory, "m1"))[-1] == (
        "stopping",
        "destroy_queue",
        "stop_timeout",
    )


async def test_a_machine_that_stops_becomes_cold_however_long_it_took(factory):
    await commit(factory, machine("m1", "stopping", state_changed_at=ago(100)))
    await commit(factory, _logged("m1", "hot", "stopping", ago(5000)))

    await run_once(fly_service([fly("m1", "stopped")]), factory)

    assert (await row(factory, "m1")).pool == "cold"


def test_the_stopping_limit_is_ten_minutes():
    assert dead_watcher.STOPPING_LIMIT_SECONDS == 600


# ---------------------------------------------------------------------------
# Orphans are adopted into the destroy queue
# ---------------------------------------------------------------------------


def _stamp(seconds_ago: float, suffix: str | None = None) -> str:
    stamp = datetime.now(timezone.utc) - timedelta(seconds=seconds_ago)
    if suffix is None:
        return stamp.isoformat()
    return stamp.replace(tzinfo=None).isoformat() + suffix


def _read_only_service(listed: list[dict], actual: list[dict] | None = None):
    """Only the two reads: any mutating call fails. A read by ID answers from
    ``actual``, by default what is listed."""
    svc = MagicMock(spec=["list_machines", "find_machine"])
    svc.list_machines = AsyncMock(return_value=listed)
    by_id = {m["id"]: m for m in (listed if actual is None else actual)}
    svc.find_machine = AsyncMock(side_effect=by_id.get)
    return svc


async def _adopt(factory, entry: dict) -> str | None:
    """Nominate ``entry``, with a read by ID that agrees."""
    return await adopt_if_confirmed(
        factory,
        _read_only_service([entry]),
        entry,
        set(),
        datetime.now(timezone.utc),
    )


async def _all_ids(factory) -> list[str]:
    async with factory() as db:
        return list(await db.scalars(select(Machine.id).order_by(Machine.id)))


@pytest.mark.parametrize(
    "overrides, adopted",
    [
        (dict(created_at=_stamp(300)), True),
        (dict(created_at=_stamp(61, "Z")), True),
        (dict(state="stopped"), True),
        (dict(created_at=_stamp(30)), False),
        (dict(name="redis-cache"), False),
        (dict(name=None), False),
        (dict(created_at=None), False),
        (dict(created_at=""), False),
        (dict(created_at="yesterday"), False),
        (dict(created_at=1700000000), False),
        (dict(created_at=_stamp(300, "")), False),
        (dict(state="destroying"), False),
        (dict(state="destroyed"), False),
    ],
    ids=[
        "old",
        "just-past-grace-z",
        "stopped",
        "within-grace",
        "other-name",
        "no-name",
        "no-created-at",
        "empty-created-at",
        "unparseable",
        "not-a-string",
        "no-offset",
        "destroying-on-fly",
        "destroyed-on-fly",
    ],
)
async def test_which_unknown_fly_machines_are_adopted(factory, overrides, adopted):
    entry = {**fly("orphan", "started"), **overrides}

    await run_once(_read_only_service([entry]), factory)

    assert await _all_ids(factory) == (["orphan"] if adopted else [])


@pytest.mark.parametrize(
    "extra, expected",
    [
        (
            dict(
                region="ams",
                private_ip="fdaa::7",
                config=dict(
                    image="registry/steel:v9",
                    guest=dict(cpu_kind="performance", cpus=4),
                ),
            ),
            ("ams", "performance-cpu-4x", "registry/steel:v9", "fdaa::7"),
        ),
        ({}, (None, None, "unknown", None)),
        (dict(config=dict(guest=dict(cpu_kind="shared"))), (None, None, "unknown", None)),
    ],
    ids=["from-fly", "nothing-given", "half-a-guest"],
)
async def test_an_adopted_row(factory, monkeypatch, extra, expected):
    monkeypatch.setattr(settings, "default_region", "syd")
    monkeypatch.setattr(settings, "machine_size", "shared-cpu-8x")
    monkeypatch.setattr(settings, "fly_browser_app", "browsers-app")
    entry = fly("orphan", "started", **extra)
    svc = _read_only_service([entry])

    await run_once(svc, factory)

    region, size, image, ip = expected
    after = await row(factory, "orphan")
    assert (after.fly_app, after.region, after.size, after.image, after.ip) == (
        "browsers-app",
        region or "syd",
        size or "shared-cpu-8x",
        image,
        ip,
    )
    assert (after.pool, after.generation, after.session_id) == ("destroy_queue", 0, None)
    assert after.hot_since is None
    assert abs((datetime.utcnow() - after.state_changed_at).total_seconds()) < 5
    assert await transitions(factory, "orphan") == [
        ("orphan", "destroy_queue", "orphan_adopted")
    ]
    assert await events(factory) == [("orphan_adopted", "orphan", None)]


async def test_an_adopted_orphan_is_deleted_by_the_processor(factory):
    svc = fly_service([fly("orphan", "started")])
    await run_once(svc, factory)
    svc.destroy_machine.assert_not_called()

    assert await process_one(svc, factory) == "orphan"

    svc.destroy_machine.assert_awaited_once_with("orphan")
    assert (await row(factory, "orphan")).pool == "destroyed"


async def test_a_destroyed_row_of_a_machine_still_on_fly_is_requeued(factory):
    await commit(factory, machine("m1", "destroyed", generation=3))

    done = await adopt_orphan(factory, fly("m1", "started"), tombstone_generation=3)

    assert done == "revived"

    after = await row(factory, "m1")
    assert (after.pool, after.generation) == ("destroy_queue", 4)
    assert await transitions(factory, "m1") == [
        ("destroyed", "destroy_queue", "orphan_tombstone_revived")
    ]
    assert await events(factory) == [("orphan_adopted", "m1", None)]


@pytest.mark.parametrize("pool", sorted(states.NOT_DESTROYED))
async def test_a_row_in_any_other_state_is_not_an_orphan(factory, pool):
    await commit(factory, machine("m1", pool, generation=2))
    before = await row(factory, "m1")

    # Not in the snapshot, as for a row inserted since it was taken.
    done = await _adopt(factory, fly("m1", "started"))

    assert done is None
    assert await row(factory, "m1") == before
    assert await transitions(factory, "m1") == []
    assert await events(factory) == []


async def test_a_row_inserted_after_the_snapshot_is_left_alone(factory):
    svc = fly_service()

    async def list_then_insert():
        await commit(factory, machine("m_new", "cold"))
        return [fly("m_new", "stopped")]

    svc.list_machines = AsyncMock(side_effect=list_then_insert)
    svc.find_machine = AsyncMock(return_value=fly("m_new", "stopped"))

    await run_once(svc, factory)

    # The row is seen before anything is asked of Fly.
    svc.find_machine.assert_not_called()
    assert (await row(factory, "m_new")).pool == "cold"
    assert await events(factory) == []


def test_ids_in_the_snapshot_are_never_orphans():
    now = datetime.now(timezone.utc)

    assert orphan_candidate(fly("m1", "started"), set(), now) is True
    assert orphan_candidate(fly("m1", "started"), {"m1"}, now) is False


async def test_a_failed_adoption_does_not_stop_the_pass(factory, monkeypatch):
    await commit(factory, machine("m1", "hot"))
    real = dead_watcher.adopt_orphan

    async def fail_for_o1(session_factory, entry, **kwargs):
        if entry["id"] == "o1":
            raise RuntimeError("database hiccup")
        return await real(session_factory, entry, **kwargs)

    monkeypatch.setattr(dead_watcher, "adopt_orphan", fail_for_o1)

    await run_once(fly_service([fly("o1", "started"), fly("o2", "started")]), factory)

    assert await _all_ids(factory) == ["m1", "o2"]
    assert (await row(factory, "m1")).pool == "destroyed"


async def test_insert_machine_if_absent(factory):
    async def insert(machine_id, pool):
        async with factory() as db:
            done = await ops.insert_machine_if_absent(
                db, machine_id, "a", "iad", "s", "i", pool=pool
            )
            await db.commit()
        return done

    assert await insert("m1", "hot") is True
    assert await insert("m1", "cold") is False
    stored = await row(factory, "m1")
    assert stored.pool == "hot" and stored.hot_since is not None
    with pytest.raises(ValueError):
        await insert("m2", "warm")


# ---------------------------------------------------------------------------
# Answers in shapes Fly does not document
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "checks",
    ["critical", {"status": "critical"}, ["critical"], [None], 5, [], None],
    ids=["string", "object", "list-of-strings", "list-of-null", "number", "empty", "null"],
)
@pytest.mark.parametrize("pool", ["hot", "assigned"])
def test_malformed_checks_are_not_critical(pool, checks):
    entry = {"id": "m1", "state": "started", "checks": checks}

    assert decide(_snap(pool), entry, NOW) is None


def test_a_critical_check_counts_among_malformed_ones():
    entry = {"id": "m1", "state": "started", "checks": [None, "x", {"status": "critical"}]}

    assert decide(_snap("hot"), entry, NOW).reason == "health_check_failed"


MALFORMED = [
    None,
    "machine",
    7,
    [],
    {},
    {"id": None},
    {"id": 5, "name": "browser-5", "state": "started"},
    {"id": ["m"], "name": "browser-list"},
    {"id": "", "name": "browser-empty"},
]


async def test_malformed_list_entries_are_ignored(factory, caplog):
    await commit(factory, machine("m1", "hot"))
    svc = fly_service([fly("m1", "stopped")])
    svc.list_machines = AsyncMock(return_value=[*MALFORMED, fly("m1", "stopped")])

    await run_once(svc, factory)

    assert (await row(factory, "m1")).pool == "cold"
    assert await _all_ids(factory) == ["m1"]
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []


@pytest.mark.parametrize(
    "entry",
    [None, "browser-x", {}, {"id": 5, "name": "browser-5"}, {"id": "a", "name": 5}],
)
def test_a_malformed_entry_is_not_an_orphan(entry):
    assert orphan_candidate(entry, set(), datetime.now(timezone.utc)) is False


async def test_an_unhashable_state_in_a_list_entry_does_not_abort_the_pass(factory):
    await commit(factory, machine("m1", "hot"))
    odd = {**fly("odd", "started"), "state": {"value": "started"}}
    svc = fly_service([fly("m1", "stopped")])
    svc.list_machines = AsyncMock(return_value=[odd, fly("m1", "stopped")])

    await run_once(svc, factory)

    assert (await row(factory, "m1")).pool == "cold"


@pytest.mark.parametrize(
    "answer", [RuntimeError("boom"), FlyResponseError("no JSON body")], ids=["error", "unusable"]
)
async def test_an_unusable_read_skips_the_repair(factory, answer):
    await commit(factory, machine("m1", "assigned", session_id="s1"), session("s1", "m1"))
    before = await row(factory, "m1")
    svc = fly_service([])
    svc.find_machine = AsyncMock(side_effect=answer)

    await run_once(svc, factory)

    assert await row(factory, "m1") == before
    assert (await session_row(factory, "s1")).status == "live"


# ---------------------------------------------------------------------------
# Confirmation reads are bounded and run a few at a time
# ---------------------------------------------------------------------------


async def _until(condition, timeout: float = 5) -> None:
    async def poll():
        while not await condition():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(poll(), timeout)


def _one_read_hangs(release: asyncio.Event):
    """m_hung never answers (until ``release``); m_late reads as stopped."""
    svc = fly_service([fly("m_late", "stopped")])

    async def find(machine_id):
        if machine_id == "m_hung":
            await release.wait()
            return None
        return fly("m_late", "stopped")

    svc.find_machine = AsyncMock(side_effect=find)
    return svc


async def _seed_hung_and_late(factory) -> None:
    # The hung one first, as it would be read first one at a time.
    await commit(factory, machine("m_hung", "hot"))
    await commit(factory, machine("m_late", "stopping", state_changed_at=ago(100)))


async def test_a_hung_read_does_not_delay_the_others(factory):
    await _seed_hung_and_late(factory)
    release = asyncio.Event()
    watching = asyncio.create_task(run_once(_one_read_hangs(release), factory))
    try:

        async def late_is_cold():
            return (await row(factory, "m_late")).pool == "cold"

        await _until(late_is_cold)
        assert not watching.done()
        assert (await row(factory, "m_hung")).pool == "hot"
    finally:
        release.set()
        await asyncio.wait_for(watching, 5)


async def test_a_read_that_runs_out_of_time_is_skipped(factory, monkeypatch, caplog):
    await _seed_hung_and_late(factory)
    before = await row(factory, "m_hung")
    monkeypatch.setattr(phases, "CONFIRM_READ_SECONDS", 0.1)

    await asyncio.wait_for(run_once(_one_read_hangs(asyncio.Event()), factory), 5)

    assert await row(factory, "m_hung") == before
    assert (await row(factory, "m_late")).pool == "cold"
    assert "skipped this pass" in caplog.text
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []


async def test_no_more_than_four_reads_at_once(factory):
    ids = [f"m{i:02}" for i in range(10)]
    await commit(factory, *(machine(i, "hot") for i in ids))
    release = asyncio.Event()
    in_flight = peak = 0
    read = []

    async def find(machine_id):
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        await release.wait()
        in_flight -= 1
        read.append(machine_id)
        return fly(machine_id, "started")

    svc = fly_service([])
    svc.find_machine = AsyncMock(side_effect=find)
    watching = asyncio.create_task(run_once(svc, factory))
    try:

        async def four_waiting():
            return in_flight >= 4

        await _until(four_waiting)
        await asyncio.sleep(0.1)  # any further read would start now
        assert in_flight == 4
    finally:
        release.set()
        await asyncio.wait_for(watching, 5)

    assert peak == 4
    assert sorted(read) == ids


async def test_a_job_that_raises_is_logged_and_the_rest_run(caplog):
    done = []

    async def ok(name):
        done.append(name)

    async def broken():
        raise RuntimeError("boom")

    await phases.run_bounded(
        [("a", broken), ("b", lambda: ok("b")), ("c", lambda: ok("c"))], limit=1
    )

    assert done == ["b", "c"]
    assert "Dead watcher failed on machine a" in caplog.text


def test_the_confirmation_bounds():
    assert (phases.CONFIRM_READ_SECONDS, phases.CONFIRM_CONCURRENCY) == (10, 4)


# ---------------------------------------------------------------------------
# An old claim sends nothing, and a young one gets only the time it has left
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "age, left",
    [(0, 90), (20, 70), (89, 1), (90, None), (100, None), (None, None)],
)
async def test_claim_time_left_by_age(factory, monkeypatch, age, left):
    now = datetime(2026, 1, 1, 12)

    async def read(db, machine_id):
        changed = None if age is None else now - timedelta(seconds=age)
        return "stopping", 2, changed, now

    monkeypatch.setattr(phases, "read_claim", read)

    assert await phases.claim_time_left(factory, "m1", "stopping", 2) == left


async def test_claim_time_left_reads_the_row(factory):
    await commit(
        factory,
        machine("m1", "stopping", generation=2, state_changed_at=ago(20)),
        machine("m_unstamped", "stopping"),
    )

    async def left(machine_id="m1", state="stopping", generation=2):
        return await phases.claim_time_left(factory, machine_id, state, generation)

    assert 65 <= await left() <= 70
    assert await left(state="destroying") is None
    assert await left(generation=1) is None
    assert await left(machine_id="nope") is None
    assert await left(machine_id="m_unstamped", generation=0) is None


# Seconds since the claim. 87 leaves less than the margin.
@pytest.mark.parametrize("age", [87, 90, 600])
async def test_an_aged_claim_sends_no_stop(factory, monkeypatch, age):
    await commit(factory, machine("m1", "cold"))
    real = phases.read_claim

    async def age_then_read(db, machine_id):
        async with factory() as other:
            # Same state and generation, only older.
            await other.execute(update(Machine).values(state_changed_at=ago(age)))
            await other.commit()
        return await real(db, machine_id)

    monkeypatch.setattr(phases, "read_claim", age_then_read)
    svc = fly_service()
    snapshot = MachineSnapshot("m1", "cold", 0, None, None)

    applied = await apply_repair(factory, svc, snapshot, Repair(STOP, "billing_leak"))

    assert applied is True
    svc.stop_machine.assert_not_called()
    after = await row(factory, "m1")
    assert (after.pool, after.generation) == ("stopping", 1)


@pytest.mark.parametrize(
    "age, budget", [(0, 30), (60, 25), (70, 15), (80, 5)], ids=["new", "60s", "70s", "80s"]
)
async def test_the_call_is_bounded_by_the_time_the_claim_has_left(
    factory, monkeypatch, age, budget
):
    """The smaller of the phase limit and the claim's remaining time less the
    margin."""
    await commit(
        factory, machine("m1", "stopping", state_changed_at=ago(age))
    )
    loop = asyncio.get_running_loop()
    ends = []

    def timeout_at(when):
        ends.append(when - loop.time())
        return asyncio.timeout_at(when)

    monkeypatch.setattr(
        phases,
        "asyncio",
        SimpleNamespace(get_running_loop=asyncio.get_running_loop, timeout_at=timeout_at),
    )
    call = AsyncMock()

    assert await phases.fly_phase(factory, "m1", "stopping", 0, call) is True

    call.assert_awaited_once()
    # The phase, then the call.
    assert ends == [pytest.approx(30, abs=1), pytest.approx(budget, abs=1)]
    assert phases.DEADLINE_MARGIN_SECONDS == 5


async def test_a_call_that_outlasts_the_claim_is_cancelled(factory, monkeypatch):
    # 20s left, and all but 0.3s of it margin: far short of the 30s phase.
    await commit(factory, machine("m1", "stopping", state_changed_at=ago(70)))
    monkeypatch.setattr(phases, "DEADLINE_MARGIN_SECONDS", 19.7)
    never = asyncio.Event()
    started = []

    async def call():
        started.append(True)
        await never.wait()

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(
            phases.fly_phase(factory, "m1", "stopping", 0, call), 5
        )

    assert started == [True]


# ---------------------------------------------------------------------------
# A stopping row with no entry into stopping in the log
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("first_retry, queued", [(700, True), (500, False)])
async def test_without_an_entry_the_earliest_retry_counts(factory, first_retry, queued):
    # Retried recently, so state_changed_at alone would never reach the limit.
    await commit(factory, machine("m1", "stopping", state_changed_at=ago(100)))
    await commit(
        factory,
        _logged("m1", "stopping", "stopping", ago(first_retry)),
        _logged("m1", "stopping", "stopping", ago(300)),
        _logged("m1", "stopping", "stopping", ago(100)),
    )
    svc = fly_service([fly("m1", "started")])

    await run_once(svc, factory)

    assert (await row(factory, "m1")).pool == (
        "destroy_queue" if queued else "stopping"
    )
    assert svc.stop_machine.await_count == (0 if queued else 1)


async def test_stopping_since_without_an_entry(factory):
    first = ago(900)
    await commit(factory, machine("m1", "stopping"), machine("m2", "stopping"))
    await commit(
        factory,
        _logged("m1", "stopping", "stopping", ago(100)),
        _logged("m1", "stopping", "stopping", first),
        _logged("m1", "stopping", "cold", ago(5000)),
        _logged("m2", "stopping", "cold", ago(5000)),
    )

    async with factory() as db:
        assert await ops.stopping_since(db, ["m1", "m2"]) == {"m1": first}


async def test_stopping_since_prefers_an_entry_to_older_retries(factory):
    entry = ago(200)
    await commit(factory, machine("m1", "stopping"))
    await commit(
        factory,
        _logged("m1", "stopping", "stopping", ago(9000)),
        _logged("m1", "hot", "stopping", entry),
        _logged("m1", "stopping", "stopping", ago(100)),
    )

    async with factory() as db:
        assert await ops.stopping_since(db, ["m1"]) == {"m1": entry}


async def test_eight_failed_stops_with_no_entry_end_in_the_destroy_queue(factory):
    await commit(factory, machine("m1", "stopping", state_changed_at=ago(100)))
    svc = fly_service([fly("m1", "started")])
    svc.stop_machine = AsyncMock(side_effect=Exception("Fly API 500"))

    pools = []
    for _ in range(8):
        await run_once(svc, factory)
        pools.append((await row(factory, "m1")).pool)
        await _age_everything(factory, 100)

    # The first retry is the oldest record; 600s after it the row is queued.
    assert pools == ["stopping"] * 6 + ["destroy_queue"] * 2
    assert svc.stop_machine.await_count == 6


# ---------------------------------------------------------------------------
# Adoption is confirmed by a read by ID
# ---------------------------------------------------------------------------


async def _logs(factory) -> list:
    return [await events(factory), await transitions(factory, "m1")]


async def test_a_stale_listing_of_a_deleted_machine_revives_nothing(factory):
    await commit(factory, machine("m1", "destroyed", generation=3))
    before = await row(factory, "m1")
    # Listed on every pass; gone when read by ID.
    svc = fly_service([fly("m1", "started")], actual=[])

    for _ in range(3):
        await run_once(svc, factory)
        assert await process_one(svc, factory) is None

    assert svc.find_machine.await_count == 3
    svc.destroy_machine.assert_not_called()
    assert await row(factory, "m1") == before
    assert await _logs(factory) == [[], []]


async def test_a_live_tombstoned_machine_is_revived_once(factory):
    await commit(factory, machine("m1", "destroyed", generation=3))
    svc = fly_service([fly("m1", "started")])

    await run_once(svc, factory)
    await run_once(svc, factory)

    svc.find_machine.assert_awaited_once_with("m1")
    after = await row(factory, "m1")
    assert (after.pool, after.generation) == ("destroy_queue", 4)
    assert await _logs(factory) == [
        [("orphan_adopted", "m1", None)],
        [("destroyed", "destroy_queue", "orphan_tombstone_revived")],
    ]


UNCONFIRMED = {
    "gone": None,
    "failed-read": RuntimeError("Fly API 500"),
    "unusable-read": FlyResponseError("no JSON body"),
    "destroying": dict(state="destroying"),
    "destroyed": dict(state="destroyed"),
    "unreadable-created-at": dict(created_at="yesterday"),
    "no-created-at": dict(created_at=None),
    "naive-created-at": dict(created_at="2020-01-01T00:00:00"),
    "too-young": dict(created_at=datetime.now(timezone.utc).isoformat()),
    "another-name": dict(name="redis-cache"),
    "timed-out": "hang",
}


@pytest.mark.parametrize("answer", UNCONFIRMED.values(), ids=UNCONFIRMED.keys())
@pytest.mark.parametrize("tombstone", [False, True], ids=["no-row", "tombstone"])
async def test_an_unconfirmed_orphan_is_not_adopted(
    factory, monkeypatch, caplog, tombstone, answer
):
    if tombstone:
        await commit(factory, machine("m1", "destroyed", generation=3))
    monkeypatch.setattr(phases, "CONFIRM_READ_SECONDS", 0.1)
    svc = _read_only_service([fly("m1", "started")])

    async def find(machine_id):
        if answer == "hang":
            await asyncio.Event().wait()
        if isinstance(answer, Exception):
            raise answer
        if answer is None:
            return None
        return {**fly("m1", "started"), **answer}

    svc.find_machine = AsyncMock(side_effect=find)

    await asyncio.wait_for(run_once(svc, factory), 5)

    svc.find_machine.assert_awaited_once_with("m1")
    if tombstone:
        assert (await row(factory, "m1")).generation == 3
    else:
        assert await _all_ids(factory) == []
    assert await _logs(factory) == [[], []]
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []


async def test_the_adopted_row_comes_from_the_read_not_the_list(factory):
    listed = fly(
        "m1",
        "started",
        name="browser-listed",
        region="ams",
        private_ip="fdaa::a",
        config=dict(image="listed:1", guest=dict(cpu_kind="shared", cpus=1)),
    )
    read = fly(
        "m1",
        "stopped",
        name="browser-read",
        region="syd",
        private_ip="fdaa::b",
        config=dict(image="read:2", guest=dict(cpu_kind="performance", cpus=8)),
    )
    svc = _read_only_service([listed], actual=[read])

    await run_once(svc, factory)

    after = await row(factory, "m1")
    assert (after.region, after.size, after.image, after.ip) == (
        "syd",
        "performance-cpu-8x",
        "read:2",
        "fdaa::b",
    )
    async with factory() as db:
        seen = [e.details for e in await ops.list_pool_events(db)]
    assert seen == ["browser-read"]


async def test_a_hung_orphan_read_does_not_delay_a_repair(factory):
    await commit(factory, machine("m_late", "stopping", state_changed_at=ago(100)))
    release = asyncio.Event()
    entry = fly("orphan", "started")
    svc = fly_service([entry, fly("m_late", "stopped")])

    async def find(machine_id):
        if machine_id == "orphan":
            await release.wait()
            return None
        return fly("m_late", "stopped")

    svc.find_machine = AsyncMock(side_effect=find)
    watching = asyncio.create_task(run_once(svc, factory))
    try:

        async def late_is_cold():
            return (await row(factory, "m_late")).pool == "cold"

        await _until(late_is_cold)
        assert not watching.done()
    finally:
        release.set()
        await asyncio.wait_for(watching, 5)


# ---------------------------------------------------------------------------
# An odd read never blocks an adoption
# ---------------------------------------------------------------------------

_GUEST = dict(cpu_kind="shared", cpus=2)
# (what the read has, the column it spoils, what the column falls back to)
ODD_SHAPES = {
    "config-string": (dict(config="nginx"), {"size": "fallback-size", "image": "unknown"}),
    "config-list": (dict(config=["x"]), {"size": "fallback-size", "image": "unknown"}),
    "guest-list": (dict(config=dict(image="i:1", guest=["x"])), {"size": "fallback-size"}),
    "cpus-string": (dict(config=dict(guest={**_GUEST, "cpus": "2"})), {"size": "fallback-size"}),
    "cpus-zero": (dict(config=dict(guest={**_GUEST, "cpus": 0})), {"size": "fallback-size"}),
    "cpus-negative": (dict(config=dict(guest={**_GUEST, "cpus": -1})), {"size": "fallback-size"}),
    "cpus-none": (dict(config=dict(guest={**_GUEST, "cpus": None})), {"size": "fallback-size"}),
    "cpus-bool": (dict(config=dict(guest={**_GUEST, "cpus": True})), {"size": "fallback-size"}),
    "cpu-kind-number": (dict(config=dict(guest={**_GUEST, "cpu_kind": 7})), {"size": "fallback-size"}),
    "cpu-kind-empty": (dict(config=dict(guest={**_GUEST, "cpu_kind": ""})), {"size": "fallback-size"}),
    "size-too-long": (dict(config=dict(guest={**_GUEST, "cpu_kind": "k" * 50})), {"size": "fallback-size"}),
    "region-number": (dict(region=123), {"region": "syd"}),
    "region-empty": (dict(region=""), {"region": "syd"}),
    "region-too-long": (dict(region="x" * 20), {"region": "syd"}),
    "image-object": (dict(config=dict(image={"ref": "x"})), {"image": "unknown"}),
    "ip-list": (dict(private_ip=["fdaa::1"]), {"ip": None}),
    "ip-empty": (dict(private_ip=""), {"ip": None}),
    "ip-too-long": (dict(private_ip="f" * 101), {"ip": None}),
}


@pytest.mark.parametrize("odd, expected", ODD_SHAPES.values(), ids=ODD_SHAPES.keys())
async def test_an_orphan_with_an_odd_read_is_adopted_with_fallbacks(
    factory, monkeypatch, caplog, odd, expected
):
    monkeypatch.setattr(settings, "default_region", "syd")
    monkeypatch.setattr(settings, "machine_size", "fallback-size")
    svc = _read_only_service(
        [fly("m1", "started")], actual=[fly("m1", "started", **odd)]
    )

    await run_once(svc, factory)

    after = await row(factory, "m1")
    assert after.pool == "destroy_queue"
    assert {column: getattr(after, column) for column in expected} == expected
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []


async def test_values_that_just_fit_their_columns_are_kept(factory):
    entry = fly(
        "m1",
        "started",
        region="r" * 10,
        private_ip="f" * 100,
        config=dict(image="i:1", guest=dict(cpu_kind="k" * 43, cpus=2)),
    )

    await run_once(_read_only_service([entry]), factory)

    after = await row(factory, "m1")
    assert (after.region, after.ip, after.size) == (
        "r" * 10,
        "f" * 100,
        "k" * 43 + "-cpu-2x",
    )


@pytest.mark.parametrize(
    "state", [{"value": "started"}, ["started"], None, 3], ids=["object", "list", "null", "number"]
)
async def test_a_listed_state_that_is_not_a_string_leaves_it_to_the_read(
    factory, caplog, state
):
    listed = {**fly("m1", "started"), "state": state}
    svc = _read_only_service([listed], actual=[fly("m1", "started")])

    await run_once(svc, factory)

    svc.find_machine.assert_awaited_once_with("m1")
    assert (await row(factory, "m1")).pool == "destroy_queue"
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []


@pytest.mark.parametrize("length, candidate", [(50, True), (51, False)])
async def test_an_id_no_row_could_hold_is_not_a_candidate(factory, length, candidate):
    machine_id = "m" * length
    svc = _read_only_service([fly(machine_id, "started", name="browser-long")])

    await run_once(svc, factory)

    assert svc.find_machine.await_count == (1 if candidate else 0)
    assert await _all_ids(factory) == ([machine_id] if candidate else [])


async def test_the_concurrency_cap_is_read_at_each_pass(factory, monkeypatch):
    monkeypatch.setattr(phases, "CONFIRM_CONCURRENCY", 2)
    await commit(factory, *(machine(f"m{i}", "hot") for i in range(6)))
    release = asyncio.Event()
    in_flight = 0

    async def find(machine_id):
        nonlocal in_flight
        in_flight += 1
        await release.wait()
        in_flight -= 1
        return fly(machine_id, "started")

    svc = fly_service([])
    svc.find_machine = AsyncMock(side_effect=find)
    watching = asyncio.create_task(run_once(svc, factory))
    try:

        async def two_waiting():
            return in_flight >= 2

        await _until(two_waiting)
        await asyncio.sleep(0.1)  # any further read would start now
        assert in_flight == 2
    finally:
        release.set()
        await asyncio.wait_for(watching, 5)


# ---------------------------------------------------------------------------
# One adoption per ID, and no revival of what was deleted since the read
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("tombstone", [False, True], ids=["no-row", "tombstone"])
async def test_an_orphan_listed_twice_is_read_adopted_and_deleted_once(
    factory, tombstone
):
    if tombstone:
        await commit(factory, machine("m1", "destroyed", generation=3))
    entry = fly("m1", "started")
    svc = fly_service([entry, entry])

    async def find(machine_id):
        await asyncio.sleep(0.05)  # both jobs would be reading at once
        return entry

    svc.find_machine = AsyncMock(side_effect=find)

    await run_once(svc, factory)
    while await process_one(svc, factory):
        pass

    svc.find_machine.assert_awaited_once_with("m1")
    svc.destroy_machine.assert_awaited_once_with("m1")
    assert (await row(factory, "m1")).pool == "destroyed"
    assert [e[0] for e in await events(factory)] == [
        "orphan_adopted",
        "machine_destroyed",
    ]


@pytest.mark.parametrize("order", ["eligible-first", "eligible-last"])
async def test_an_ineligible_duplicate_does_not_hide_an_orphan(factory, order):
    """Fly lists the machine twice and one copy lacks a name and a creation
    time. The copy that qualifies still gets its one confirmation."""
    eligible = fly("m1", "started")
    bare = {"id": "m1", "state": "started"}
    listing = [eligible, bare] if order == "eligible-first" else [bare, eligible]
    svc = fly_service(listing, actual=[eligible])

    await run_once(svc, factory)

    svc.find_machine.assert_awaited_once_with("m1")
    assert (await row(factory, "m1")).pool == "destroy_queue"
    svc.destroy_machine.assert_not_awaited()


async def _delete_through_the_queue(factory) -> None:
    """What another adopter and the processor do: queue, pop, finalise."""
    async with factory() as db:
        await ops.transition_machine(
            db, "m1", states.DESTROY_QUEUE, {states.DESTROYED, states.DESTROY_QUEUE}
        )
        await ops.pop_destroy_queue(db)
        assert await ops.finalize_destroyed(db, "m1", {states.DESTROYING})
        await db.commit()


@pytest.mark.parametrize("before", ["tombstone", "no-row"])
async def test_a_delete_finished_after_the_read_is_not_undone(factory, before):
    """no-row: the row appears and is finalised while the read is in flight."""
    if before == "tombstone":
        await commit(factory, machine("m1", "destroyed", generation=3))
    svc = fly_service([fly("m1", "started")])
    after_delete = []

    async def find(machine_id):
        if before == "no-row":
            await commit(factory, machine("m1", "destroy_queue"))
        await _delete_through_the_queue(factory)
        after_delete.append(await row(factory, "m1"))
        return fly("m1", "started")  # answered before the delete took effect

    svc.find_machine = AsyncMock(side_effect=find)

    await run_once(svc, factory)

    assert await row(factory, "m1") == after_delete[0]
    assert after_delete[0].pool == "destroyed"
    assert await events(factory) == []
    assert await process_one(svc, factory) is None


@pytest.mark.parametrize("confirmed", [None, 2, 4], ids=["none", "older", "newer"])
async def test_only_the_confirmed_tombstone_is_revived(factory, confirmed):
    await commit(factory, machine("m1", "destroyed", generation=3))
    before = await row(factory, "m1")

    done = await adopt_orphan(
        factory, fly("m1", "started"), tombstone_generation=confirmed
    )

    assert done is None
    assert await row(factory, "m1") == before
    assert await _logs(factory) == [[], []]


# ---------------------------------------------------------------------------
# A list entry with no usable state is read by ID
# ---------------------------------------------------------------------------

NO_STATE = {"missing": ..., "empty": "", "null": None, "object": {"v": "started"}}


def _stateless(machine_id: str, state) -> dict:
    entry = fly(machine_id, "started")
    if state is ...:
        del entry["state"]
    else:
        entry["state"] = state
    return entry


@pytest.mark.parametrize("state", NO_STATE.values(), ids=NO_STATE.keys())
async def test_drift_behind_an_unusable_list_state_is_repaired(factory, state):
    await commit(factory, machine("m1", "cold"))
    svc = fly_service([_stateless("m1", state)], actual=[fly("m1", "started")])

    await run_once(svc, factory)

    svc.find_machine.assert_awaited_once_with("m1")
    svc.stop_machine.assert_awaited_once_with("m1")
    assert await transitions(factory, "m1") == [("cold", "stopping", "billing_leak")]


@pytest.mark.parametrize("state", NO_STATE.values(), ids=NO_STATE.keys())
async def test_a_healthy_machine_behind_one_is_read_and_left(factory, state):
    await commit(factory, machine("m1", "hot"))
    before = await row(factory, "m1")
    svc = fly_service([_stateless("m1", state)], actual=[fly("m1", "started")])

    await run_once(svc, factory)

    svc.find_machine.assert_awaited_once_with("m1")
    assert await row(factory, "m1") == before
    assert await events(factory) == []


@pytest.mark.parametrize("state", NO_STATE.values(), ids=NO_STATE.keys())
@pytest.mark.parametrize("pool", sorted(IN_FLIGHT))
async def test_an_unusable_list_state_does_not_cut_the_deadline_short(
    factory, pool, state
):
    await commit(factory, machine("m1", pool, state_changed_at=ago(10)))
    before = await row(factory, "m1")
    svc = fly_service([_stateless("m1", state)], actual=[])

    await run_once(svc, factory)

    svc.find_machine.assert_not_called()
    assert await row(factory, "m1") == before


@pytest.mark.parametrize("state", NO_STATE.values(), ids=NO_STATE.keys())
async def test_a_queued_machine_behind_one_and_gone_is_finalised(factory, state):
    await commit(factory, machine("m1", "destroy_queue"))
    svc = fly_service([_stateless("m1", state)], actual=[])

    await run_once(svc, factory)

    assert (await row(factory, "m1")).pool == "destroyed"


# ---------------------------------------------------------------------------
# The re-check's own time counts against the claim
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("delay, sent", [(2.5, False), (0.1, True)], ids=["slow", "quick"])
async def test_a_slow_recheck_cannot_stretch_the_claim(
    factory, monkeypatch, delay, sent
):
    """About 2s are left when the clock is sampled; the delay comes after."""
    await commit(factory, machine("m1", "cold"))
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
    snapshot = MachineSnapshot("m1", "cold", 0, None, None)

    await apply_repair(factory, svc, snapshot, Repair(STOP, "billing_leak"))

    assert svc.stop_machine.await_count == (1 if sent else 0)
    assert (await row(factory, "m1")).pool == "stopping"


# ---------------------------------------------------------------------------
# A starting row past its deadline is made hot only if the browser is ready
# ---------------------------------------------------------------------------


@pytest.fixture
def no_recheck_pause(monkeypatch):
    monkeypatch.setattr(dead_watcher, "READY_RECHECK_PAUSE_SECONDS", 0)


def _starting(factory, age=200):
    """Past the 150s starting deadline, inside the 300s fallback."""
    return commit(factory, machine("m1", "starting", state_changed_at=ago(age)))


def _started_svc():
    return fly_service([fly("m1", "started", started_ago=600)])


async def test_a_ready_starting_row_is_made_hot(factory, no_recheck_pause):
    await _starting(factory)
    svc = _started_svc()

    await run_once(svc, factory)

    svc.browser_ready.assert_awaited_once_with("m1")
    assert (await row(factory, "m1")).pool == "hot"


async def test_not_ready_twice_queues_it_for_destroy(factory, no_recheck_pause):
    await _starting(factory)
    svc = _started_svc()
    svc.browser_ready = AsyncMock(return_value=False)

    await run_once(svc, factory)

    assert svc.browser_ready.await_count == 2
    assert (await row(factory, "m1")).pool == "destroy_queue"
    assert (await transitions(factory, "m1"))[-1][2] == "start_not_ready"


async def test_not_ready_then_ready_is_made_hot(factory, no_recheck_pause):
    await _starting(factory)
    svc = _started_svc()
    svc.browser_ready = AsyncMock(side_effect=[False, True])

    await run_once(svc, factory)

    assert (await row(factory, "m1")).pool == "hot"


async def test_the_second_probe_waits_the_recheck_pause(factory, monkeypatch):
    monkeypatch.setattr(dead_watcher, "READY_RECHECK_PAUSE_SECONDS", 0.2)
    await _starting(factory)
    svc = _started_svc()
    times = []

    async def not_ready(machine_id):
        times.append(asyncio.get_running_loop().time())
        return False

    svc.browser_ready = AsyncMock(side_effect=not_ready)

    await run_once(svc, factory)

    assert len(times) == 2 and times[1] - times[0] >= 0.2


@pytest.mark.parametrize(
    "answers",
    [
        [ReadinessUnknown("exec answered 500")],
        [ReadinessUnknown("exec answered 429")],
        [ReadinessUnknown("exec answered a body without an exit code")],
        [RuntimeError("connection reset")],
        [False, ReadinessUnknown("exec answered 500")],
    ],
    ids=["500", "429", "unrecognised-body", "transport", "not-ready-then-500"],
)
async def test_a_probe_fly_could_not_answer_never_destroys_the_machine(
    factory, no_recheck_pause, caplog, answers
):
    await _starting(factory)
    svc = _started_svc()
    svc.browser_ready = AsyncMock(side_effect=answers)

    with caplog.at_level(logging.WARNING):
        await run_once(svc, factory)

    assert (await row(factory, "m1")).pool == "starting"
    assert await transitions(factory, "m1") == []
    assert "readiness could not be probed; skipped this pass" in caplog.text
    assert "the list was stale" not in caplog.text


async def test_a_probe_unavailable_for_too_long_falls_back_to_steel_health(
    factory, no_recheck_pause, caplog
):
    """Past the starting deadline plus the extra (300s in all), a row the
    probe cannot judge is decided on steel_health alone: passing → hot."""
    limit = phases.STARTING_DEADLINE_SECONDS + dead_watcher.PROBE_UNAVAILABLE_EXTRA_SECONDS
    assert limit == 300
    await _starting(factory, age=limit + 5)
    svc = _started_svc()
    svc.browser_ready = AsyncMock(side_effect=ReadinessUnknown("exec answered 500"))

    with caplog.at_level(logging.WARNING):
        await run_once(svc, factory)

    assert (await row(factory, "m1")).pool == "hot"
    assert "readiness probe is unavailable" in caplog.text


async def test_just_inside_the_extra_it_is_still_skipped(factory, no_recheck_pause):
    limit = phases.STARTING_DEADLINE_SECONDS + dead_watcher.PROBE_UNAVAILABLE_EXTRA_SECONDS
    await _starting(factory, age=limit - 5)
    svc = _started_svc()
    svc.browser_ready = AsyncMock(side_effect=ReadinessUnknown("exec answered 500"))

    await run_once(svc, factory)

    assert (await row(factory, "m1")).pool == "starting"


async def test_a_critical_row_past_the_extra_is_still_start_unhealthy(factory):
    await _starting(factory, age=400)
    svc = fly_service([fly("m1", "started", critical=True, started_ago=600)])

    await run_once(svc, factory)

    svc.browser_ready.assert_not_called()
    assert (await transitions(factory, "m1"))[-1][2] == "start_unhealthy"


async def test_no_probe_for_a_critical_or_stopped_starting_row(factory):
    await commit(
        factory,
        machine("m1", "starting", state_changed_at=ago(1000)),
        machine("m2", "starting", state_changed_at=ago(1000)),
    )
    svc = fly_service([
        fly("m1", "started", critical=True, started_ago=600),
        fly("m2", "stopped"),
    ])

    await run_once(svc, factory)

    svc.browser_ready.assert_not_called()
    assert (await row(factory, "m1")).pool == "destroy_queue"  # start_unhealthy
    assert (await row(factory, "m2")).pool == "cold"


async def test_the_probe_is_gated_on_leadership(factory):
    from tests.leader_support import Switch

    await _starting(factory)
    svc = _started_svc()
    switch = Switch()
    real_find = svc.find_machine.side_effect

    async def find_then_lose(machine_id):
        found = real_find(machine_id)
        switch.lose()
        return found

    svc.find_machine.side_effect = find_then_lose

    await run_once(svc, factory, is_leader=switch)

    svc.browser_ready.assert_not_called()
    assert (await row(factory, "m1")).pool == "starting"
