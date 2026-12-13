"""The guarded machine state transition: guard, generation, running time,
pickers, and the flows and routes built on it (in-memory SQLite).

Row locks do not exist on SQLite; the concurrency side of the guard is in
tests/pg/test_transitions.py.
"""

from datetime import datetime, timedelta
from math import ceil
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.config import settings
from app.db import operations as ops
from app.db import states
from app.db.engine import get_db
from app.db.models import Machine, MachineStateTransition, Session
from app.main import app
from app.routers.sessions import set_pool_manager
from app.routers.ui import set_services
from app.services.pool_manager import PoolManager
from tests.leader_support import AlwaysLeads

LONG_AGO = datetime(2020, 1, 1)
# Allowance for the clock moving while a test runs.
SLACK = 5


class _BreakLoop(BaseException):
    """Ends a worker loop after one pass. Not an Exception, so the loop's own
    handlers do not swallow it."""


def _machine(machine_id: str, pool: str, **overrides) -> Machine:
    fields = dict(
        id=machine_id,
        pool=pool,
        fly_app="fleet-browsers",
        region="iad",
        size="shared-cpu-2x",
        image="test:latest",
        ip="fdaa::1",
    )
    fields.update(overrides)
    return Machine(**fields)


async def _add(db, *machines: Machine) -> None:
    db.add_all(machines)
    await db.flush()


async def _row(db, machine_id: str):
    """The stored columns, read around the session's identity map."""
    table = Machine.__table__
    return (
        await db.execute(select(table).where(table.c.id == machine_id))
    ).one()


async def _log(db, machine_id: str) -> list[tuple]:
    stmt = (
        select(MachineStateTransition)
        .where(MachineStateTransition.machine_id == machine_id)
        .order_by(MachineStateTransition.id)
    )
    return [
        (t.from_state, t.to_state, t.reason)
        for t in (await db.execute(stmt)).scalars()
    ]


async def _write_behind_orm(db, machine_id: str, **values) -> None:
    """Change the row without telling the session's copy of it."""
    await db.execute(
        update(Machine)
        .where(Machine.id == machine_id)
        .values(**values)
        .execution_options(synchronize_session=False)
    )


async def _backdate_hot_since(db, machine_id: str, seconds: int) -> None:
    # Half a second extra: elapsed time is floored to whole seconds, and the
    # SQLite clock (milliseconds) can read just behind utcnow().
    since = datetime.utcnow() - timedelta(seconds=seconds + 0.5)
    await _write_behind_orm(db, machine_id, hot_since=since)


def _cost(seconds: int) -> int:
    return ceil(seconds * (settings.hourly_rate / 3600) * 100)


def _assert_about(actual: int, expected: int) -> None:
    assert expected <= actual <= expected + SLACK, actual


def _assert_now(stamp: datetime) -> None:
    assert abs((datetime.utcnow() - stamp).total_seconds()) < SLACK, stamp


# ---------------------------------------------------------------------------
# A guard that does not hold writes nothing
# ---------------------------------------------------------------------------


async def _assert_untouched(db, machine_id: str, before) -> None:
    assert await _row(db, machine_id) == before
    assert await _log(db, machine_id) == []


@pytest.mark.parametrize("finalize", [False, True], ids=["transition", "finalize"])
async def test_wrong_expected_state_does_not_apply(db_session, finalize):
    await _add(
        db_session,
        _machine("m1", "hot", generation=3, state_changed_at=LONG_AGO, hot_since=LONG_AGO),
    )
    before = await _row(db_session, "m1")

    if finalize:
        result = await ops.finalize_destroyed(db_session, "m1", {states.DESTROYING})
    else:
        result = await ops.transition_machine(
            db_session, "m1", states.COLD, {states.ASSIGNED, states.STARTING}
        )

    assert result.applied is False
    assert not result
    assert result.from_state == "hot"
    assert result.found_generation == 3
    assert result.generation is None
    await _assert_untouched(db_session, "m1", before)


async def test_wrong_expected_generation_does_not_apply(db_session):
    await _add(
        db_session,
        _machine("m1", "hot", generation=3, state_changed_at=LONG_AGO, hot_since=LONG_AGO),
    )
    before = await _row(db_session, "m1")

    result = await ops.transition_machine(
        db_session, "m1", states.COLD, {states.HOT}, expected_generation=2
    )

    assert result.applied is False
    assert result.from_state == "hot"
    assert result.found_generation == 3
    assert result.generation is None
    await _assert_untouched(db_session, "m1", before)


async def test_expected_generation_zero_is_checked(db_session):
    """0 is a real generation, not "no generation given"."""
    await _add(db_session, _machine("m1", "hot", generation=1))

    result = await ops.transition_machine(
        db_session, "m1", states.COLD, {states.HOT}, expected_generation=0
    )

    assert result.applied is False
    assert (await _row(db_session, "m1")).pool == "hot"


async def test_missing_machine_does_not_apply(db_session):
    for result in (
        await ops.transition_machine(db_session, "nope", states.COLD, {states.HOT}),
        await ops.finalize_destroyed(db_session, "nope", {states.DESTROYING}),
    ):
        assert result.applied is False
        assert result.from_state is None
        assert result.found_generation is None
        assert result.generation is None
    assert await _log(db_session, "nope") == []


# ---------------------------------------------------------------------------
# The guard reads the database, not the session's copy
# ---------------------------------------------------------------------------


async def test_guard_refuses_what_only_the_stale_copy_allows(db_session):
    await _add(db_session, _machine("m1", "hot"))
    loaded = await ops.get_machine(db_session, "m1")
    await _write_behind_orm(db_session, "m1", pool="assigned", generation=7)
    assert loaded.pool == "hot"  # the copy really is stale

    result = await ops.transition_machine(db_session, "m1", states.COLD, {states.HOT})

    assert result.applied is False
    assert result.from_state == "assigned"
    assert result.found_generation == 7
    assert (await _row(db_session, "m1")).pool == "assigned"


async def test_guard_applies_what_the_database_allows(db_session):
    await _add(db_session, _machine("m1", "hot"))
    loaded = await ops.get_machine(db_session, "m1")
    await _write_behind_orm(db_session, "m1", pool="assigned", generation=7)

    result = await ops.transition_machine(
        db_session, "m1", states.COLD, {states.ASSIGNED}, expected_generation=7
    )

    assert result.applied
    assert result.from_state == "assigned"
    assert result.generation == 8
    # The session's copy follows an applied transition.
    assert (loaded.pool, loaded.generation) == ("cold", 8)
    assert loaded.state_changed_at is not None
    assert await _log(db_session, "m1") == [("assigned", "cold", None)]


async def test_pending_orm_changes_survive_the_refresh(db_session):
    """Refreshing the session's copy must not throw away unflushed edits."""
    await _add(db_session, _machine("m1", "assigned", session_id="sess_1"))
    loaded = await ops.get_machine(db_session, "m1")
    loaded.session_id = None

    assert await ops.transition_machine(db_session, "m1", states.COLD, {states.ASSIGNED})

    assert loaded.session_id is None
    assert (await _row(db_session, "m1")).session_id is None


# ---------------------------------------------------------------------------
# Generation, timestamp and log on every applied transition
# ---------------------------------------------------------------------------


async def test_every_transition_bumps_generation_stamps_and_logs(db_session):
    await ops.create_machine_record(
        db_session, "m1", "fleet-browsers", "iad", "shared-cpu-2x", "test:latest"
    )
    created = await _row(db_session, "m1")
    assert created.generation == 0
    _assert_now(created.state_changed_at)
    stamps = [created.state_changed_at]
    generation = 0

    async def check(reported: int, pool: str) -> None:
        nonlocal generation
        generation += 1
        row = await _row(db_session, "m1")
        assert reported == row.generation == generation
        assert row.pool == pool
        _assert_now(row.state_changed_at)
        assert row.state_changed_at >= stamps[-1]
        stamps.append(row.state_changed_at)

    claim = await ops.claim_cold_machine(db_session)
    assert claim.machine.generation == claim.generation
    await check(claim.generation, "starting")

    moved = await ops.transition_machine(
        db_session, "m1", states.HOT, {states.STARTING}, reason="warmed"
    )
    await check(moved.generation, "hot")

    claim = await ops.claim_hot_machine(db_session)
    await check(claim.generation, "assigned")

    moved = await ops.transition_machine(
        db_session, "m1", states.DESTROY_QUEUE, {states.ASSIGNED}, reason="done"
    )
    await check(moved.generation, "destroy_queue")

    claim = await ops.pop_destroy_queue(db_session)
    await check(claim.generation, "destroying")

    moved = await ops.finalize_destroyed(
        db_session, "m1", {states.DESTROYING}, reason="gone"
    )
    await check(moved.generation, "destroyed")

    assert await _log(db_session, "m1") == [
        ("cold", "starting", "start"),
        ("starting", "hot", "warmed"),
        ("hot", "assigned", "session_claim"),
        ("assigned", "destroy_queue", "done"),
        ("destroy_queue", "destroying", "destroy_processor"),
        ("destroying", "destroyed", "gone"),
    ]


async def test_state_changed_at_is_replaced(db_session):
    await _add(db_session, _machine("m1", "hot", state_changed_at=LONG_AGO))

    assert await ops.transition_machine(db_session, "m1", states.COLD, {states.HOT})

    _assert_now((await _row(db_session, "m1")).state_changed_at)


async def test_create_machine_record_starts_the_clock_only_when_running(db_session):
    for machine_id, pool in (("m_hot", "hot"), ("m_cold", "cold")):
        await ops.create_machine_record(
            db_session, machine_id, "a", "iad", "s", "i", pool=pool
        )

    assert (await _row(db_session, "m_hot")).hot_since is not None
    assert (await _row(db_session, "m_cold")).hot_since is None
    with pytest.raises(ValueError):
        await ops.create_machine_record(
            db_session, "m_bad", "a", "iad", "s", "i", pool="warm"
        )


# ---------------------------------------------------------------------------
# Programming errors raise
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "to_state, expected_from, error",
    [
        ("warm", {"hot"}, ValueError),
        ("cold", {"hot", "warm"}, ValueError),
        ("cold", "hot", TypeError),
        ("cold", set(), ValueError),
        ("destroyed", {"hot"}, ValueError),
    ],
    ids=["unknown-target", "unknown-expected", "bare-string", "empty", "destroyed"],
)
async def test_transition_input_errors_raise(db_session, to_state, expected_from, error):
    await _add(db_session, _machine("m1", "hot"))
    before = await _row(db_session, "m1")

    with pytest.raises(error):
        await ops.transition_machine(db_session, "m1", to_state, expected_from)

    await _assert_untouched(db_session, "m1", before)


@pytest.mark.parametrize(
    "expected_from, error",
    [("destroying", TypeError), (set(), ValueError), ({"gone"}, ValueError)],
    ids=["bare-string", "empty", "unknown"],
)
async def test_finalize_input_errors_raise(db_session, expected_from, error):
    await _add(db_session, _machine("m1", "destroying"))

    with pytest.raises(error):
        await ops.finalize_destroyed(db_session, "m1", expected_from)

    assert (await _row(db_session, "m1")).pool == "destroying"


# ---------------------------------------------------------------------------
# Running time and cost
# ---------------------------------------------------------------------------


async def _move(db, machine_id: str, to_state: str, from_state: str):
    result = await ops.transition_machine(db, machine_id, to_state, {from_state})
    assert result.applied, result
    return await _row(db, machine_id)


async def test_running_time_over_a_cold_started_lifecycle(db_session):
    await _add(db_session, _machine("m1", "cold"))

    row = await _move(db_session, "m1", "starting", "cold")
    assert row.hot_since is None

    row = await _move(db_session, "m1", "assigned", "starting")
    _assert_now(row.hot_since)

    await _backdate_hot_since(db_session, "m1", 100)
    started = (await _row(db_session, "m1")).hot_since
    row = await _move(db_session, "m1", "stopping", "assigned")
    assert row.hot_since == started
    assert row.total_hot_seconds == 0

    # 100 further seconds pass while the machine is stopping.
    await _backdate_hot_since(db_session, "m1", 200)
    row = await _move(db_session, "m1", "cold", "stopping")
    _assert_about(row.total_hot_seconds, 200)
    assert row.hot_since is None
    assert row.cost_cents is None
    assert row.destroyed_at is None


async def test_running_time_accumulates_into_cost_on_destroy(db_session):
    await _add(db_session, _machine("m1", "cold", total_hot_seconds=1000))

    await _move(db_session, "m1", "starting", "cold")
    await _move(db_session, "m1", "hot", "starting")
    await _backdate_hot_since(db_session, "m1", 300)
    started = (await _row(db_session, "m1")).hot_since

    row = await _move(db_session, "m1", "assigned", "hot")
    assert row.hot_since == started

    row = await _move(db_session, "m1", "destroy_queue", "assigned")
    assert (row.hot_since, row.total_hot_seconds) == (started, 1000)

    claim = await ops.pop_destroy_queue(db_session)
    assert claim.machine.hot_since == started

    assert await ops.finalize_destroyed(db_session, "m1", {states.DESTROYING})
    row = await _row(db_session, "m1")
    _assert_about(row.total_hot_seconds, 1300)
    assert row.hot_since is None
    _assert_now(row.destroyed_at)
    assert row.cost_cents == _cost(row.total_hot_seconds)
    assert row.cost_cents > 0


async def test_never_running_machine_costs_nothing(db_session):
    await _add(db_session, _machine("m1", "cold"))
    await _move(db_session, "m1", "destroy_queue", "cold")
    await ops.pop_destroy_queue(db_session)

    assert await ops.finalize_destroyed(db_session, "m1", {states.DESTROYING})

    row = await _row(db_session, "m1")
    assert row.total_hot_seconds == 0
    assert row.cost_cents == 0


async def test_clock_set_in_the_future_never_subtracts_time(db_session):
    await _add(db_session, _machine("m1", "hot", total_hot_seconds=50))
    await _write_behind_orm(
        db_session, "m1", hot_since=datetime.utcnow() + timedelta(hours=1)
    )

    row = await _move(db_session, "m1", "cold", "hot")

    assert row.total_hot_seconds == 50
    assert row.hot_since is None


async def test_cold_started_session_accrues_running_time(
    db_session, db_engine, mock_machine_svc, mock_session_svc, mock_proxy_svc
):
    """The bug this ticket fixes: a cold-started session counted as zero."""
    await _add(db_session, _machine("m_cold", "cold"))
    await db_session.commit()
    manager = PoolManager(
        mock_machine_svc, mock_session_svc, mock_proxy_svc,
        session_factory=async_sessionmaker(db_engine, expire_on_commit=False),
    )

    session = await manager.create_session(ttl=300)

    row = await _row(db_session, "m_cold")
    assert row.pool == "assigned"
    assert row.session_id == session["id"]
    assert row.hot_since is not None

    await _backdate_hot_since(db_session, "m_cold", 120)
    await db_session.commit()
    await manager.release_session(session["id"])

    row = await _row(db_session, "m_cold")
    assert row.pool == "cold"
    assert row.session_id is None
    _assert_about(row.total_hot_seconds, 120)
    assert row.hot_since is None


# ---------------------------------------------------------------------------
# Pickers
# ---------------------------------------------------------------------------


async def test_claim_cold_never_returns_an_excluded_machine(db_session):
    await _add(db_session, _machine("m_a", "cold"))

    assert await ops.claim_cold_machine(db_session, exclude={"m_a"}) is None
    assert (await _row(db_session, "m_a")).pool == "cold"
    assert await _log(db_session, "m_a") == []

    await _add(db_session, _machine("m_b", "cold"))
    claim = await ops.claim_cold_machine(db_session, exclude={"m_a"})

    assert claim.machine.id == "m_b"
    assert (await _row(db_session, "m_a")).pool == "cold"


async def test_pickers_ignore_other_states(db_session):
    await _add(
        db_session,
        _machine("m_prov", "provisioning"),
        _machine("m_starting", "starting"),
        _machine("m_destroying", "destroying"),
        _machine("m_destroyed", "destroyed"),
    )

    assert await ops.claim_hot_machine(db_session) is None
    assert await ops.claim_cold_machine(db_session) is None
    assert await ops.pop_destroy_queue(db_session) is None


async def test_pop_takes_unstamped_rows_first_then_the_oldest(db_session):
    now = datetime.utcnow()
    # IDs run against the expected order, so ordering by ID alone would fail.
    await _add(
        db_session,
        _machine("m_a_newest", "destroy_queue", state_changed_at=now - timedelta(minutes=1)),
        _machine("m_b_oldest", "destroy_queue", state_changed_at=now - timedelta(hours=1)),
        _machine("m_c_unstamped", "destroy_queue"),
        _machine("m_0_in_flight", "destroying", state_changed_at=LONG_AGO),
    )

    popped = []
    while claim := await ops.pop_destroy_queue(db_session):
        popped.append(claim.machine.id)

    assert popped == ["m_c_unstamped", "m_b_oldest", "m_a_newest"]
    assert (await _row(db_session, "m_0_in_flight")).generation == 0


# ---------------------------------------------------------------------------
# Counts
# ---------------------------------------------------------------------------


async def test_counts_cover_every_state_but_destroyed(db_session):
    await _add(db_session, *(_machine(f"m_{s}", s) for s in sorted(states.ALL)))

    counts = await ops.count_machines_by_pool(db_session)

    assert counts == {state: 1 for state in states.ALL - {states.DESTROYED}}


# ---------------------------------------------------------------------------
# Workers
# ---------------------------------------------------------------------------


@pytest.fixture
def factory(db_engine):
    return async_sessionmaker(db_engine, expire_on_commit=False)


async def _commit(factory, *machines: Machine) -> None:
    async with factory() as db:
        db.add_all(machines)
        await db.commit()


async def _stored(factory, machine_id: str):
    async with factory() as db:
        return await _row(db, machine_id)


async def _run_once(module: str, loop, factory, machine_svc) -> None:
    with patch(f"{module}.async_session_factory", factory):
        with patch(f"{module}.asyncio.sleep", side_effect=_BreakLoop):
            with pytest.raises(_BreakLoop):
                await loop(machine_svc, leadership=AlwaysLeads())


async def test_failed_destroy_goes_to_the_back_of_the_queue(factory):
    from app.workers.dead_watcher import dead_watcher_loop
    from app.workers.destroy_processor import destroy_processor_loop

    hour_ago = datetime.utcnow() - timedelta(hours=1)
    waiting_since = datetime.utcnow() - timedelta(minutes=1)
    await _commit(
        factory,
        _machine("m_fails", "destroy_queue", generation=4, state_changed_at=hour_ago),
        _machine("m_waiting", "destroy_queue", state_changed_at=waiting_since),
    )
    svc = MagicMock()
    svc.destroy_machine = AsyncMock(side_effect=Exception("Fly API 500"))
    svc.list_machines = AsyncMock(
        return_value=[{"id": "m_fails"}, {"id": "m_waiting"}]
    )
    svc.find_machine = AsyncMock(side_effect=lambda machine_id: {"id": machine_id})

    await _run_once(
        "app.workers.destroy_processor", destroy_processor_loop, factory, svc
    )

    svc.destroy_machine.assert_awaited_once_with("m_fails")
    row = await _stored(factory, "m_fails")
    assert (row.pool, row.generation) == ("destroying", 5)

    # Once past its deadline, the watcher puts it back.
    async with factory() as db:
        await _write_behind_orm(db, "m_fails", state_changed_at=hour_ago)
        await db.commit()
    await _run_once("app.workers.dead_watcher", dead_watcher_loop, factory, svc)

    row = await _stored(factory, "m_fails")
    assert (row.pool, row.generation) == ("destroy_queue", 6)
    _assert_now(row.state_changed_at)
    async with factory() as db:
        assert (await ops.pop_destroy_queue(db)).machine.id == "m_waiting"


async def test_dead_watcher_costs_a_machine_missing_from_fly(factory):
    from app.workers.dead_watcher import dead_watcher_loop

    await _commit(
        factory,
        _machine("m_ran", "hot", hot_since=datetime.utcnow() - timedelta(seconds=600.5)),
        _machine("m_never_ran", "cold"),
    )
    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=[])
    svc.find_machine = AsyncMock(return_value=None)

    await _run_once("app.workers.dead_watcher", dead_watcher_loop, factory, svc)

    ran = await _stored(factory, "m_ran")
    assert ran.pool == "destroyed"
    _assert_about(ran.total_hot_seconds, 600)
    assert ran.hot_since is None
    assert ran.cost_cents == _cost(ran.total_hot_seconds)
    assert ran.cost_cents > 0

    never_ran = await _stored(factory, "m_never_ran")
    assert never_ran.pool == "destroyed"
    assert never_ran.cost_cents == 0


# ---------------------------------------------------------------------------
# HTTP: pool status, dashboard and the admin machine actions
# ---------------------------------------------------------------------------

ADMIN = {"Authorization": "Bearer admin-secret"}


@pytest.fixture
def machine_svc():
    svc = MagicMock()
    svc.stop_machine = AsyncMock()
    svc.start_machine = AsyncMock()
    svc.destroy_machine = AsyncMock()
    svc.cordon = AsyncMock()
    svc.wait_for_state = AsyncMock(return_value=True)
    svc.find_machine = AsyncMock(return_value={"id": "m1", "state": "stopped"})
    # The browser answers once the machine was started (see boot_browser).
    from tests.worker_support import boot_browser

    boot_browser(svc)
    return svc


@pytest_asyncio.fixture
async def client(factory, machine_svc, monkeypatch):
    async def override_get_db():
        async with factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    monkeypatch.setattr(settings, "admin_token", "admin-secret")
    monkeypatch.setattr(settings, "api_keys", "test-key")
    app.dependency_overrides[get_db] = override_get_db
    # The admin routes use the pool manager, on the test database.
    set_services(
        machine_svc,
        PoolManager(machine_svc, MagicMock(), MagicMock(), session_factory=factory),
    )
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as http:
        yield http
    app.dependency_overrides.clear()


@pytest.mark.parametrize(
    "path, headers",
    [
        ("/pool/status", {"Authorization": "Bearer test-key"}),
        ("/api/ui/dashboard", ADMIN),
    ],
    ids=["pool-status", "dashboard"],
)
async def test_status_reports_destroying_and_provisioning(client, factory, path, headers):
    await _commit(
        factory,
        _machine("m_prov1", "provisioning"),
        _machine("m_prov2", "provisioning"),
        _machine("m_destroying", "destroying"),
        _machine("m_destroyed", "destroyed"),
    )

    response = await client.get(path, headers=headers)

    assert response.status_code == 200
    body = response.json()
    pool = body.get("pool", body)
    assert pool["provisioning"] == 2
    assert pool["destroying"] == 1
    assert pool["total"] == 3


ACTIONS = {
    "stop": ("POST", "/api/ui/machines/m1/stop"),
    "start": ("POST", "/api/ui/machines/m1/start"),
    "destroy": ("DELETE", "/api/ui/machines/m1"),
}
ON_THE_DESTROY_PATH = ["destroy_queue", "destroying", "destroyed"]


@pytest.mark.parametrize("pool", ON_THE_DESTROY_PATH)
@pytest.mark.parametrize("action", sorted(ACTIONS))
async def test_admin_action_on_the_destroy_path_is_refused(
    client, factory, machine_svc, action, pool
):
    await _commit(
        factory, _machine("m1", pool, generation=2, state_changed_at=LONG_AGO)
    )
    before = await _stored(factory, "m1")

    response = await client.request(*ACTIONS[action], headers=ADMIN)

    assert response.status_code == 409
    assert pool in response.json()["detail"]
    assert await _stored(factory, "m1") == before
    async with factory() as db:
        assert await _log(db, "m1") == []
    assert machine_svc.method_calls == []


# What each action accepts (see pool_manager.ADMIN_*_FROM): stop takes hot and
# assigned, start takes cold, destroy takes everything not on the destroy path.
NOT_ACCEPTED = [
    ("stop", pool) for pool in ("provisioning", "cold", "starting", "stopping")
] + [
    ("start", pool)
    for pool in ("provisioning", "starting", "hot", "assigned", "stopping")
]


@pytest.mark.parametrize("action, pool", NOT_ACCEPTED)
async def test_admin_action_on_a_state_it_does_not_accept_is_refused(
    client, factory, machine_svc, action, pool
):
    """409 before any Fly call, with nothing changed in the database."""
    await _commit(
        factory, _machine("m1", pool, generation=2, state_changed_at=LONG_AGO)
    )
    before = await _stored(factory, "m1")

    response = await client.request(*ACTIONS[action], headers=ADMIN)

    assert response.status_code == 409
    assert pool in response.json()["detail"]
    assert await _stored(factory, "m1") == before
    async with factory() as db:
        assert await _log(db, "m1") == []
    assert machine_svc.method_calls == []


@pytest.mark.parametrize("pool", ["hot", "assigned"])
async def test_admin_stop_accepted_states_go_through_the_stop_flow(
    client, factory, machine_svc, pool
):
    await _commit(factory, _machine("m1", pool))

    response = await client.request(*ACTIONS["stop"], headers=ADMIN)

    assert response.status_code == 200, response.text
    assert response.json() == {"status": "stopped"}
    row = await _stored(factory, "m1")
    assert (row.pool, row.generation, row.session_id) == ("cold", 2, None)
    async with factory() as db:
        assert await _log(db, "m1") == [
            (pool, "stopping", "admin_stop"),
            ("stopping", "cold", "admin_stop"),
        ]
    machine_svc.cordon.assert_awaited_once_with("m1")
    machine_svc.stop_machine.assert_awaited_once_with("m1")


async def test_admin_start_of_a_cold_machine_warms_it_up(client, factory, machine_svc):
    await _commit(factory, _machine("m1", "cold"))

    response = await client.request(*ACTIONS["start"], headers=ADMIN)

    assert response.status_code == 200, response.text
    row = await _stored(factory, "m1")
    assert (row.pool, row.generation) == ("hot", 2)
    async with factory() as db:
        assert await _log(db, "m1") == [
            ("cold", "starting", "admin_start"),
            ("starting", "hot", "admin_start"),
        ]
    machine_svc.start_machine.assert_awaited_once_with("m1")
    machine_svc.wait_for_state.assert_awaited_once()


@pytest.mark.parametrize(
    "pool", ["provisioning", "cold", "starting", "hot", "assigned", "stopping"]
)
async def test_admin_destroy_accepts_everything_off_the_destroy_path(
    client, factory, machine_svc, pool
):
    await _commit(factory, _machine("m1", pool))

    response = await client.request(*ACTIONS["destroy"], headers=ADMIN)

    assert response.status_code == 200, response.text
    row = await _stored(factory, "m1")
    assert (row.pool, row.generation) == ("destroy_queue", 1)
    async with factory() as db:
        assert await _log(db, "m1") == [(pool, "destroy_queue", "admin_destroy")]
    assert machine_svc.method_calls == []


async def test_admin_destroy_of_an_assigned_machine_ends_its_session_in_one_transaction(
    client, factory, machine_svc
):
    """The session ends and the machine is queued together, never through
    cold, with the link cleared and no Fly call."""
    await _commit(
        factory,
        _machine("m1", "assigned", session_id="s1"),
        Session(id="s1", machine_id="m1", status="live", ttl=600),
    )

    response = await client.request(*ACTIONS["destroy"], headers=ADMIN)

    assert response.status_code == 200, response.text
    async with factory() as db:
        assert await _log(db, "m1") == [("assigned", "destroy_queue", "admin_destroy")]
        session = await ops.get_session(db, "s1")
        assert (session.status, session.release_reason) == ("released", "admin_destroy")
    row = await _stored(factory, "m1")
    assert (row.pool, row.session_id) == ("destroy_queue", None)
    assert machine_svc.method_calls == []


async def test_admin_stop_of_an_assigned_machine_ends_its_session(
    client, factory, machine_svc
):
    await _commit(
        factory,
        _machine("m1", "assigned", session_id="s1"),
        Session(id="s1", machine_id="m1", status="live", ttl=600),
    )

    response = await client.request(*ACTIONS["stop"], headers=ADMIN)

    assert response.status_code == 200, response.text
    async with factory() as db:
        session = await ops.get_session(db, "s1")
        assert (session.status, session.release_reason) == ("released", "admin_stop")
    assert (await _stored(factory, "m1")).pool == "cold"


# ---------------------------------------------------------------------------
# A failure after the claim aborts the allocation
# ---------------------------------------------------------------------------


class _MetricFailed(Exception):
    pass


async def test_failure_after_a_cold_start_aborts_the_request_and_leaves_the_machine_starting(
    client, factory, mock_machine_svc, mock_session_svc, mock_proxy_svc, monkeypatch,
    caplog,
):
    """The retry covers only the Fly start and wait. A database error after
    the start aborts the request: no other machine is tried, no session is
    written, and the machine stays ``starting`` (not cold: Fly started it)
    for the dead watcher."""
    await _commit(factory, _machine("m_cold1", "cold"), _machine("m_cold2", "cold"))
    set_pool_manager(
        PoolManager(
            mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory=factory
        )
    )
    record = AsyncMock(side_effect=[_MetricFailed("metrics down"), None, None])
    monkeypatch.setattr(ops, "record_boot_metric", record)

    response = await client.post(
        "/sessions", json={"ttl": 300}, headers={"Authorization": "Bearer test-key"}
    )

    assert response.status_code == 502, response.text
    assert response.json()["code"] == "session_create_failed"
    # The error is logged, with the request's ID, not sent to the client.
    assert "metrics down" not in response.text
    logged = [r for r in caplog.records if "metrics down" in r.getMessage()]
    assert logged and logged[0].request_id == response.headers["x-request-id"]
    mock_machine_svc.start_machine.assert_awaited_once()
    async with factory() as db:
        rows = {m: await _row(db, m) for m in ("m_cold1", "m_cold2")}
        starting = [m for m, r in rows.items() if r.pool == "starting"]
        assert len(starting) == 1
        (claimed,) = starting
        other = "m_cold2" if claimed == "m_cold1" else "m_cold1"
        assert (rows[claimed].session_id, rows[claimed].generation) == (None, 1)
        assert await _log(db, claimed) == [("cold", "starting", "session_cold_start")]
        # The other machine was never tried.
        assert (rows[other].pool, rows[other].generation) == ("cold", 0)
        assert await _log(db, other) == []
        assert await ops.list_sessions(db) == []


# ---------------------------------------------------------------------------
# The watcher ends a session only if it is this machine's and the machine moved
# ---------------------------------------------------------------------------


def _session(session_id: str, machine_id: str, status: str) -> Session:
    return Session(id=session_id, machine_id=machine_id, status=status, ttl=600)


@pytest.mark.parametrize(
    "status, bound_to, moved, ends_as",
    [
        ("live", "m1", True, "lost"),
        ("live", "m1", False, "live"),
        ("released", "m1", True, "released"),
        ("live", "m_other", True, "live"),
    ],
    ids=["ours-and-moved", "did-not-move", "no-longer-live", "bound-elsewhere"],
)
async def test_watcher_ends_only_its_machines_live_session(
    db_session, status, bound_to, moved, ends_as
):
    from app.workers.dead_watcher import MOVE, MachineSnapshot, Repair, _commit_repair

    await _add(db_session, _machine("m1", "assigned", session_id="s1"))
    db_session.add(_session("s1", bound_to, status))
    await db_session.flush()
    # A generation the row does not have: the move is refused.
    snapshot = MachineSnapshot("m1", "assigned", 0 if moved else 9, None, "s1")
    repair = Repair(MOVE, "gone", to_state=states.COLD, session_reason="machine_stopped")

    result = await _commit_repair(db_session, snapshot, repair)

    # The generation the move produced, or None.
    assert result == (1 if moved else None)
    assert (await _row(db_session, "m1")).pool == ("cold" if moved else "assigned")
    assert (await ops.get_session(db_session, "s1")).status == ends_as
    events = [e.event_type for e in await ops.list_pool_events(db_session)]
    assert events == (["session_lost"] if ends_as == "lost" else [])
    # The link is cleared whenever the machine moved.
    assert (await _row(db_session, "m1")).session_id == (None if moved else "s1")


# ---------------------------------------------------------------------------
# The session link of a transition
# ---------------------------------------------------------------------------


async def _linked_transition(db, finalize: bool, expected: str, **kwargs):
    if finalize:
        return await ops.finalize_destroyed(db, "m1", {expected}, **kwargs)
    return await ops.transition_machine(db, "m1", states.COLD, {expected}, **kwargs)


@pytest.mark.parametrize("finalize", [False, True], ids=["transition", "finalize"])
@pytest.mark.parametrize(
    "kwargs, link",
    [
        ({}, "s_old"),
        ({"session_id": ops.KEEP}, "s_old"),
        ({"session_id": None}, None),
        ({"session_id": "s_new"}, "s_new"),
    ],
    ids=["default", "keep", "clear", "set"],
)
async def test_transition_writes_the_session_link_as_told(
    db_session, finalize, kwargs, link
):
    await _add(db_session, _machine("m1", "assigned", session_id="s_old"))

    assert await _linked_transition(db_session, finalize, states.ASSIGNED, **kwargs)

    assert (await _row(db_session, "m1")).session_id == link


@pytest.mark.parametrize("finalize", [False, True], ids=["transition", "finalize"])
async def test_a_refused_transition_leaves_the_session_link(db_session, finalize):
    await _add(db_session, _machine("m1", "assigned", session_id="s_old"))

    result = await _linked_transition(db_session, finalize, states.HOT, session_id=None)

    assert not result.applied
    assert (await _row(db_session, "m1")).session_id == "s_old"
