"""The worker lease and the worker gating against real Postgres (ticket 06).

Contenders have connections of their own. Expiry is the database clock's:
either waited out with a short patched lease or set with SQL. The local
deadline is kept on a clock the test moves wherever the instant matters. Fly
is always a mock.
"""

import asyncio
import logging
from datetime import datetime, timedelta
from itertools import count
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, select, text, update

from app.config import settings
from app.db import operations as ops
from app.db import states
from app.db.engine import get_db
from app.db.models import (
    Machine,
    MachineStateTransition,
    PoolConfig,
    Session,
    WorkerLease,
)
from app.main import app
from app.routers import sessions as sessions_router
from app.routers import ui
from app.services.pool_manager import PoolManager
from app.services.proxy_service import ProxyService
from app.workers import dead_watcher, destroy_processor, leader, phases, replenisher, ttl_enforcer
from app.workers.leader import (
    HELD,
    NOT_HELD,
    NOT_RELEASED,
    RELEASE_FAILED,
    RELEASED,
    UNKNOWN,
    LeaderLease,
)
from tests.leader_support import FakeClock, LeadingFly, after_nth, run_cycles, utc_iso
from tests.pg.helpers import (
    DEFAULT_TIMEOUT,
    Gate,
    backend_pid,
    gated,
    make_machine,
    run_together,
    wait_until_blocked,
)
from tests.worker_support import fly

VALID_FOR = leader.LEASE_SECONDS - leader.SAFETY_MARGIN_SECONDS


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def lease_of(pg_sessions, holder: str, clock=None) -> LeaderLease:
    return LeaderLease(pg_sessions, holder=holder, clock=clock or FakeClock())


async def stored(pg_sessions) -> tuple[str, datetime] | None:
    async with pg_sessions() as db:
        return await ops.read_lease(db, leader.LEASE_NAME)


async def db_now(pg_sessions) -> datetime:
    async with pg_sessions() as db:
        return await ops.db_utc_now(db)


async def set_expiry(pg_sessions, seconds: int) -> None:
    """Make the stored lease expire ``seconds`` from now (negative: ago)."""
    async with pg_sessions() as db:
        await db.execute(
            update(WorkerLease).values(
                expires_at=ops.utc_now_plus(ops.literal(seconds))
            )
        )
        await db.commit()


async def until(condition, timeout: float = 5.0) -> None:
    async def poll():
        while not condition():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(poll(), timeout)


# ---------------------------------------------------------------------------
# 1. Two contenders: exactly one becomes leader
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("start", ["no-row", "expired-row"])
async def test_of_concurrent_contenders_exactly_one_becomes_leader(pg_sessions, start):
    for round_number in range(5):
        async with pg_sessions() as db:
            await db.execute(delete(WorkerLease))
            await db.commit()
        if start == "expired-row":
            assert await lease_of(pg_sessions, "gone").attempt() == HELD
            await set_expiry(pg_sessions, -1)
        contenders = [
            lease_of(pg_sessions, f"c{round_number}-{i}") for i in range(8)
        ]

        outcomes = await run_together(8, lambda i: contenders[i].attempt())

        assert sorted(outcomes) == [HELD] + [NOT_HELD] * 7
        winner = contenders[outcomes.index(HELD)]
        assert (await stored(pg_sessions))[0] == winner.holder
        assert [c.is_leader() for c in contenders] == [c is winner for c in contenders]


async def test_a_contender_waits_for_an_uncommitted_acquire_and_then_loses(pg_sessions):
    async with pg_sessions() as first:
        holder_pid = await backend_pid(first)
        assert await ops.acquire_lease(first, "workers", "a", 30)
        pids: list[int] = []

        async def second() -> bool:
            async with pg_sessions() as db:
                pids.append(await backend_pid(db))
                held = await ops.acquire_lease(db, "workers", "b", 30)
                await db.commit()
                return held

        task = asyncio.create_task(second())
        await wait_until_blocked(pg_sessions, task, pids, holder_pid)
        await first.commit()

    assert await asyncio.wait_for(task, DEFAULT_TIMEOUT) is False
    assert (await stored(pg_sessions))[0] == "a"


# ---------------------------------------------------------------------------
# 2. The holder stops renewing: taken over after expiry and not before
# ---------------------------------------------------------------------------


async def test_a_lease_lasts_thirty_seconds_by_the_database_clock(pg_sessions):
    before = await db_now(pg_sessions)
    await lease_of(pg_sessions, "a").attempt()
    after = await db_now(pg_sessions)

    expires = (await stored(pg_sessions))[1]
    length = timedelta(seconds=leader.LEASE_SECONDS)
    assert before + length <= expires <= after + length


async def test_a_renewal_extends_the_lease(pg_sessions):
    a = lease_of(pg_sessions, "a")
    await a.attempt()
    await set_expiry(pg_sessions, 2)

    assert await a.attempt() == HELD

    left = (await stored(pg_sessions))[1] - await db_now(pg_sessions)
    assert timedelta(seconds=28) < left <= timedelta(seconds=30)


async def test_an_unexpired_lease_is_not_taken_over(pg_sessions):
    a, b = lease_of(pg_sessions, "a"), lease_of(pg_sessions, "b")
    await a.attempt()
    await set_expiry(pg_sessions, 3600)
    before = await stored(pg_sessions)

    assert await b.attempt() == NOT_HELD
    assert await stored(pg_sessions) == before

    await set_expiry(pg_sessions, -1)
    assert await b.attempt() == HELD
    assert (await stored(pg_sessions))[0] == "b"


async def test_a_holder_that_stops_renewing_is_taken_over_after_expiry_and_not_before(
    pg_sessions, monkeypatch
):
    monkeypatch.setattr(leader, "LEASE_SECONDS", 1)
    monkeypatch.setattr(leader, "SAFETY_MARGIN_SECONDS", 0.4)
    a = LeaderLease(pg_sessions, holder="a")
    b = LeaderLease(pg_sessions, holder="b")
    assert await a.attempt() == HELD
    expires = (await stored(pg_sessions))[1]
    a_led_when_b_took_over = None
    refusals = 0

    async def contend():
        nonlocal a_led_when_b_took_over, refusals
        while await b.attempt() != HELD:
            refusals += 1
            await asyncio.sleep(0.05)
        a_led_when_b_took_over = a.is_leader()

    await asyncio.wait_for(contend(), 5)

    # b's row expires one lease after the statement that took it ran.
    taken_at = (await stored(pg_sessions))[1] - timedelta(seconds=1)
    assert refusals >= 1
    assert taken_at >= expires
    # The old holder stopped leading before anyone else could take the row.
    assert a_led_when_b_took_over is False
    assert await a.attempt() == NOT_HELD


async def test_the_renewal_task_keeps_a_lease_past_its_length(pg_sessions, monkeypatch):
    monkeypatch.setattr(leader, "LEASE_SECONDS", 1)
    monkeypatch.setattr(leader, "SAFETY_MARGIN_SECONDS", 0.3)
    monkeypatch.setattr(leader, "RENEW_INTERVAL_SECONDS", 0.1)
    a = LeaderLease(pg_sessions, holder="a")
    b = LeaderLease(pg_sessions, holder="b")
    await a.start()
    try:
        for _ in range(15):
            await asyncio.sleep(0.1)
            assert a.is_leader()
            assert await b.attempt() == NOT_HELD
    finally:
        await a.stop()


# ---------------------------------------------------------------------------
# 3. A renewal slow to return shortens the local deadline
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("where", ["before", "after"], ids=["slow-to-send", "slow-to-answer"])
async def test_a_slow_renewal_shortens_the_local_deadline(pg_sessions, monkeypatch, where):
    clock = FakeClock()
    a = lease_of(pg_sessions, "a", clock)
    await a.attempt()
    first_deadline = a.deadline
    clock.advance(10)
    began = clock()
    gate = Gate()
    monkeypatch.setattr(leader, "acquire_lease", gated(ops.acquire_lease, **{where: gate}))

    renewal = asyncio.create_task(a.attempt())
    await gate.reached()
    clock.advance(8)
    # Nothing moves while the answer is awaited.
    assert a.deadline == first_deadline
    gate.open()
    assert await asyncio.wait_for(renewal, DEFAULT_TIMEOUT) == HELD

    assert a.deadline == began + VALID_FOR
    assert a.deadline - clock() == VALID_FOR - 8
    clock.advance(VALID_FOR - 8)
    assert not a.is_leader()


# ---------------------------------------------------------------------------
# 4. A renewal that fails leaves the deadline unchanged
# ---------------------------------------------------------------------------


async def assert_failed_renewal_changes_nothing(a: LeaderLease, clock, renew) -> None:
    deadline = a.deadline
    row_before = None
    clock.advance(10)

    assert await asyncio.wait_for(renew(), DEFAULT_TIMEOUT) == UNKNOWN

    assert a.deadline == deadline
    assert a.is_leader()
    clock.advance(deadline - clock() - 0.001)
    assert a.is_leader()
    clock.advance(0.001)
    assert not a.is_leader()


@pytest_asyncio.fixture
async def holding(pg_sessions):
    """Run a locking statement in a transaction kept open for the test."""
    db = pg_sessions()

    async def hold(statement: str):
        await db.execute(text(statement))

    yield hold
    await db.rollback()
    await db.close()


async def test_a_renewal_whose_statement_errors_changes_nothing(pg_sessions, monkeypatch):
    clock = FakeClock()
    a = lease_of(pg_sessions, "a", clock)
    await a.attempt()
    before = await stored(pg_sessions)

    async def broken(db, *args):
        await db.execute(text("SELECT 1 / 0"))

    monkeypatch.setattr(leader, "acquire_lease", broken)

    await assert_failed_renewal_changes_nothing(a, clock, a.attempt)
    assert await stored(pg_sessions) == before


@pytest.mark.parametrize(
    "lock",
    [
        "SELECT * FROM worker_leases FOR UPDATE",
        "LOCK TABLE worker_leases IN ACCESS EXCLUSIVE MODE",
    ],
    ids=["row", "table"],
)
async def test_a_renewal_whose_lock_wait_runs_out_changes_nothing(
    pg_sessions, monkeypatch, holding, lock
):
    monkeypatch.setattr(leader, "LEASE_DB_TIMEOUT", "200ms")
    # Long enough that only the database's own bound can end the wait.
    monkeypatch.setattr(leader, "LEASE_CALL_SECONDS", 8.0)
    clock = FakeClock()
    a = lease_of(pg_sessions, "a", clock)
    await a.attempt()
    await holding(lock)
    loop = asyncio.get_running_loop()
    started = loop.time()

    await assert_failed_renewal_changes_nothing(a, clock, a.attempt)

    assert loop.time() - started < 4


async def test_a_renewal_that_runs_out_of_application_time_changes_nothing(
    pg_sessions, monkeypatch, holding
):
    monkeypatch.setattr(leader, "LEASE_DB_TIMEOUT", "30s")
    monkeypatch.setattr(leader, "LEASE_CALL_SECONDS", 0.3)
    clock = FakeClock()
    a = lease_of(pg_sessions, "a", clock)
    await a.attempt()
    await holding("SELECT * FROM worker_leases FOR UPDATE")

    await assert_failed_renewal_changes_nothing(a, clock, a.attempt)


@pytest.mark.parametrize("operation", ["attempt", "_release"])
async def test_lease_statements_are_bounded_in_the_database(
    pg_sessions, monkeypatch, operation
):
    name = {"attempt": "acquire_lease", "_release": "release_lease"}[operation]
    real = getattr(ops, name)
    seen = []

    async def spy(db, *args):
        for setting in (
            "statement_timeout", "lock_timeout", "idle_in_transaction_session_timeout",
        ):
            seen.append(await db.scalar(text(f"SHOW {setting}")))
        return await real(db, *args)

    monkeypatch.setattr(leader, name, spy)

    await getattr(lease_of(pg_sessions, "a"), operation)()

    assert seen == [leader.LEASE_DB_TIMEOUT] * 2 + [leader.LEASE_IDLE_TIMEOUT]
    assert seen == ["2s", "2s", "5s"]


async def test_a_release_whose_lock_wait_runs_out_is_not_reported_released(
    pg_sessions, monkeypatch, holding, caplog
):
    monkeypatch.setattr(leader, "LEASE_DB_TIMEOUT", "200ms")
    caplog.set_level(logging.INFO, logger=leader.__name__)
    a = lease_of(pg_sessions, "a")
    await a.attempt()
    await holding("SELECT * FROM worker_leases FOR UPDATE")

    assert await asyncio.wait_for(a.stop(), DEFAULT_TIMEOUT) == RELEASE_FAILED

    assert "Worker lease released by" not in caplog.text
    assert (await stored(pg_sessions))[0] == "a"


# ---------------------------------------------------------------------------
# 5. A holder stalled past its deadline makes no Fly call of any kind
# ---------------------------------------------------------------------------

FULL_CREATION = [
    "create_machine", "wait_for_state", "stop_machine", "find_machine",
    "update_machine", "find_machine",
]


def expired_session(session_id: str, machine_id: str) -> Session:
    now = datetime.utcnow()
    return Session(
        id=session_id, machine_id=machine_id, status="live", ttl=600,
        started_at=now - timedelta(seconds=700),
        expires_at=now - timedelta(seconds=100),
    )


async def configure(pg_sessions, **values) -> None:
    async with pg_sessions() as db:
        await db.execute(update(PoolConfig).values(**values))
        await db.commit()


async def states_of(pg_sessions) -> dict[str, str]:
    async with pg_sessions() as db:
        rows = await db.execute(select(Machine.id, Machine.pool))
        return dict(rows.all())


async def session_statuses(pg_sessions) -> dict[str, str]:
    async with pg_sessions() as db:
        rows = await db.execute(select(Session.id, Session.status))
        return dict(rows.all())


# --- Setting up each worker's work ---


async def setup_create(pg_sessions, pg_seed, rec):
    await configure(pg_sessions, desired_pool_size=1, warm_pool_min=0)


async def setup_warm(pg_sessions, pg_seed, rec):
    await configure(pg_sessions, desired_pool_size=1, warm_pool_min=1)
    await pg_seed(make_machine("m1", pool="cold"))


async def setup_ttl(pg_sessions, pg_seed, rec):
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1", hot_since=datetime.utcnow()),
        expired_session("s1", "m1"),
    )


async def setup_destroy(pg_sessions, pg_seed, rec):
    await pg_seed(make_machine("m1", pool="destroy_queue"))


async def setup_watch_cold_started(pg_sessions, pg_seed, rec):
    """A billing leak: the watcher claims a stop and sends it."""
    await pg_seed(make_machine("m1", pool="cold"))
    rec.listed = [fly("m1", "started")]
    rec.entries["m1"] = fly("m1", "started")


async def setup_watch_hot_stopped(pg_sessions, pg_seed, rec):
    """A database-only repair, decided from a read by ID."""
    await pg_seed(make_machine("m1", pool="hot"))
    rec.listed = [fly("m1", "stopped")]
    rec.entries["m1"] = fly("m1", "stopped")


async def setup_watch_orphan(pg_sessions, pg_seed, rec):
    rec.listed = [fly("m_orphan", "started", name="browser-orphan")]
    rec.entries["m_orphan"] = rec.listed[0]


async def run_loop(monkeypatch, worker: str, pg_sessions, rec, leadership) -> None:
    """One cycle of the worker's own loop, as the application runs it."""
    if worker == "replenisher":
        module = replenisher
        loop = replenisher.replenisher_loop(rec.svc, pg_sessions, leadership=leadership)
    elif worker == "ttl_enforcer":
        module = ttl_enforcer
        loop = ttl_enforcer.ttl_enforcer_loop(
            rec.svc, MagicMock(), ProxyService(rec.svc), pg_sessions, leadership=leadership
        )
    elif worker == "destroy_processor":
        module = destroy_processor
        loop = destroy_processor.destroy_processor_loop(
            rec.svc, pg_sessions, leadership=leadership
        )
    else:
        module = dead_watcher
        loop = dead_watcher.dead_watcher_loop(rec.svc, pg_sessions, leadership=leadership)
    await run_cycles(monkeypatch, module, loop)


# The instant leadership passes. ``fly``: while the nth call of that name is
# in flight. ``step``: just as the nth run of a step returns; the re-check
# before a Fly call is ``phases.read_claim``. ``reads``: what successive reads
# by ID answer, where a poll must go on.
def during(name: str, nth: int = 1):
    return ("fly", name, nth)


def after_step(owner, name: str, nth: int = 1):
    return ("step", owner, name, nth)


def in_recheck(nth: int = 1):
    return ("step", phases, "read_claim", nth)


def stalled(id, worker, setup, instant, calls, machines, reads=()):
    return pytest.param(worker, setup, instant, calls, machines, list(reads), id=id)


STALLS = [
    # --- Replenisher: creation and set-up ---
    stalled("create-before-create", "replenisher", setup_create,
            after_step(replenisher, "get_pool_config", 2), [], {}),
    stalled("create-after-create", "replenisher", setup_create,
            during("create_machine"), FULL_CREATION[:1], {"m_new": "provisioning"}),
    stalled("create-recheck-before-boot-wait", "replenisher", setup_create,
            in_recheck(1), FULL_CREATION[:1], {"m_new": "provisioning"}),
    stalled("create-during-boot-wait", "replenisher", setup_create,
            during("wait_for_state"), FULL_CREATION[:2], {"m_new": "provisioning"}),
    stalled("create-recheck-before-stop", "replenisher", setup_create,
            in_recheck(2), FULL_CREATION[:2], {"m_new": "provisioning"}),
    stalled("create-during-stop", "replenisher", setup_create,
            during("stop_machine"), FULL_CREATION[:3], {"m_new": "provisioning"}),
    stalled("create-between-stop-poll-reads", "replenisher", setup_create,
            during("find_machine"), FULL_CREATION[:4], {"m_new": "provisioning"},
            reads=["started"]),
    stalled("create-after-stop-poll", "replenisher", setup_create,
            during("find_machine"), FULL_CREATION[:4], {"m_new": "provisioning"}),
    stalled("create-recheck-before-update", "replenisher", setup_create,
            in_recheck(4), FULL_CREATION[:4], {"m_new": "provisioning"}),
    stalled("create-during-update", "replenisher", setup_create,
            during("update_machine"), FULL_CREATION[:5], {"m_new": "provisioning"}),
    stalled("create-between-final-poll-reads", "replenisher", setup_create,
            during("find_machine", 2), FULL_CREATION[:6], {"m_new": "provisioning"},
            reads=["stopped", "started"]),
    # --- Replenisher: warm-up ---
    stalled("warm-before-claim", "replenisher", setup_warm,
            after_step(replenisher, "_warm_counts"), [], {"m1": "cold"}),
    stalled("warm-recheck-before-start", "replenisher", setup_warm,
            in_recheck(1), [], {"m1": "starting"}),
    stalled("warm-between-start-and-wait", "replenisher", setup_warm,
            during("start_machine"), ["start_machine"], {"m1": "starting"}),
    # --- TTL enforcer ---
    stalled("ttl-before-release", "ttl_enforcer", setup_ttl,
            after_step(ttl_enforcer, "expired_session_ids"), [], {"m1": "assigned"}),
    stalled("ttl-recheck-before-cordon", "ttl_enforcer", setup_ttl,
            in_recheck(1), [], {"m1": "stopping"}),
    stalled("ttl-during-cordon", "ttl_enforcer", setup_ttl,
            during("cordon"), ["cordon"], {"m1": "stopping"}),
    stalled("ttl-recheck-before-stop", "ttl_enforcer", setup_ttl,
            in_recheck(2), ["cordon"], {"m1": "stopping"}),
    stalled("ttl-during-stop", "ttl_enforcer", setup_ttl,
            during("stop_machine"), ["cordon", "stop_machine"], {"m1": "stopping"}),
    stalled("ttl-between-poll-reads", "ttl_enforcer", setup_ttl,
            during("find_machine"), ["cordon", "stop_machine", "find_machine"],
            {"m1": "stopping"}, reads=["started"]),
    # --- Destroy processor ---
    stalled("destroy-recheck-before-delete", "destroy_processor", setup_destroy,
            in_recheck(1), [], {"m1": "destroying"}),
    # --- Dead watcher ---
    stalled("watch-before-list", "dead_watcher", setup_watch_cold_started,
            after_step(dead_watcher, "take_snapshot"), [], {"m1": "cold"}),
    stalled("watch-after-list", "dead_watcher", setup_watch_cold_started,
            during("list_machines"), ["list_machines"], {"m1": "cold"}),
    stalled("watch-before-stop-repair", "dead_watcher", setup_watch_cold_started,
            during("find_machine"), ["list_machines", "find_machine"], {"m1": "cold"}),
    stalled("watch-recheck-before-stop", "dead_watcher", setup_watch_cold_started,
            in_recheck(1), ["list_machines", "find_machine"], {"m1": "stopping"}),
    stalled("watch-before-database-repair", "dead_watcher", setup_watch_hot_stopped,
            during("find_machine"), ["list_machines", "find_machine"], {"m1": "hot"}),
    stalled("orphan-before-read", "dead_watcher", setup_watch_orphan,
            during("list_machines"), ["list_machines"], {}),
    stalled("orphan-before-adoption", "dead_watcher", setup_watch_orphan,
            during("find_machine"), ["list_machines", "find_machine"], {}),
]


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest_asyncio.fixture
async def holder(pg_sessions, clock) -> LeaderLease:
    lease = lease_of(pg_sessions, "stalled", clock)
    assert await lease.attempt() == HELD
    return lease


@pytest.fixture
def proxy_domain(monkeypatch):
    monkeypatch.setattr(settings, "browser_proxy_domain", "proxy.test")


@pytest.mark.parametrize("worker, setup, instant, calls, machines, reads", STALLS)
async def test_a_stalled_holder_makes_no_further_fly_call(
    pg_sessions, pg_seed, holder, clock, proxy_domain, monkeypatch, caplog,
    worker, setup, instant, calls, machines, reads,
):
    rec = LeadingFly(holder.is_leader)
    await setup(pg_sessions, pg_seed, rec)
    rec.read_states = reads
    if instant[0] == "fly":
        rec.after(instant[1], instant[2], clock.stall)
        fired = None
    else:
        fired = after_nth(monkeypatch, instant[1], instant[2], instant[3], clock.stall)

    await run_loop(monkeypatch, worker, pg_sessions, rec, holder)

    assert not holder.is_leader(), "the stall never happened"
    assert fired is None or fired
    assert rec.calls == [(name, True) for name in calls]
    assert await states_of(pg_sessions) == machines
    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == []


# Without a stall each of those flows runs to its end, so the cases above stop
# it short of calls it would otherwise make.
UNSTALLED = [
    pytest.param("replenisher", setup_create, FULL_CREATION, {"m_new": "cold"}, id="create"),
    pytest.param("replenisher", setup_warm, ["start_machine", "wait_for_state", "browser_healthy"],
                 {"m1": "hot"}, id="warm"),
    pytest.param("ttl_enforcer", setup_ttl, ["cordon", "stop_machine", "find_machine"],
                 {"m1": "cold"}, id="ttl"),
    pytest.param("destroy_processor", setup_destroy, ["destroy_machine"],
                 {"m1": "destroyed"}, id="destroy"),
    pytest.param("dead_watcher", setup_watch_cold_started,
                 ["list_machines", "find_machine", "stop_machine"], {"m1": "stopping"},
                 id="watch-stop"),
    pytest.param("dead_watcher", setup_watch_hot_stopped,
                 ["list_machines", "find_machine"], {"m1": "cold"}, id="watch-database"),
    pytest.param("dead_watcher", setup_watch_orphan, ["list_machines", "find_machine"],
                 {"m_orphan": "destroy_queue"}, id="orphan"),
]


@pytest.mark.parametrize("worker, setup, calls, machines", UNSTALLED)
async def test_a_holder_that_keeps_leading_makes_every_call(
    pg_sessions, pg_seed, holder, proxy_domain, monkeypatch, worker, setup, calls, machines
):
    rec = LeadingFly(holder.is_leader)
    await setup(pg_sessions, pg_seed, rec)

    await run_loop(monkeypatch, worker, pg_sessions, rec, holder)

    assert rec.calls == [(name, True) for name in calls]
    assert await states_of(pg_sessions) == machines


async def test_the_ttl_enforcer_begins_no_further_release_once_stalled(
    pg_sessions, pg_seed, holder, clock, monkeypatch
):
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"),
        make_machine("m2", pool="assigned", session_id="s2"),
        expired_session("s1", "m1"),
        expired_session("s2", "m2"),
    )
    rec = LeadingFly(holder.is_leader)
    after_nth(monkeypatch, PoolManager, "begin_release", 1, clock.stall)

    await run_loop(monkeypatch, "ttl_enforcer", pg_sessions, rec, holder)

    assert sorted((await session_statuses(pg_sessions)).values()) == ["live", "released"]
    assert sorted((await states_of(pg_sessions)).values()) == ["assigned", "stopping"]
    assert rec.calls == []


async def test_a_holder_whose_deadline_has_passed_does_nothing_at_all(
    pg_sessions, pg_seed, holder, clock, monkeypatch
):
    await configure(pg_sessions, desired_pool_size=5, warm_pool_min=2)
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"),
        expired_session("s1", "m1"),
        make_machine("m2", pool="cold"),
        make_machine("m3", pool="destroy_queue"),
    )
    rec = LeadingFly(holder.is_leader)
    clock.stall()
    before = await states_of(pg_sessions)

    for worker in ("replenisher", "ttl_enforcer", "destroy_processor", "dead_watcher"):
        await run_loop(monkeypatch, worker, pg_sessions, rec, holder)

    assert rec.calls == []
    assert await states_of(pg_sessions) == before
    assert await session_statuses(pg_sessions) == {"s1": "live"}


# ---------------------------------------------------------------------------
# 6. A stale process shutting down does not release the new holder's lease
# ---------------------------------------------------------------------------


async def test_a_stale_holder_shutting_down_leaves_the_new_holders_lease(
    pg_sessions, caplog
):
    caplog.set_level(logging.INFO, logger=leader.__name__)
    clock = FakeClock()
    a, b = lease_of(pg_sessions, "a", clock), lease_of(pg_sessions, "b")
    await a.attempt()
    await set_expiry(pg_sessions, -1)
    assert await b.attempt() == HELD
    before = await stored(pg_sessions)
    # a has not noticed yet: it still believes it leads.
    assert a.is_leader()

    assert await a.stop() == NOT_RELEASED

    assert await stored(pg_sessions) == before
    assert b.is_leader()
    assert await b.attempt() == HELD
    assert "Worker lease released by" not in caplog.text


# ---------------------------------------------------------------------------
# 7. A clean shutdown hands over within one renewal interval
# ---------------------------------------------------------------------------


async def test_after_a_clean_stop_the_next_attempt_takes_the_lease(pg_sessions):
    a, b = lease_of(pg_sessions, "a"), lease_of(pg_sessions, "b")
    await a.attempt()
    assert await b.attempt() == NOT_HELD

    assert await a.stop() == RELEASED

    assert await stored(pg_sessions) is None
    assert not a.is_leader()
    assert await b.attempt() == HELD
    assert b.is_leader()


async def test_a_waiting_process_takes_over_within_one_renewal_interval(
    pg_sessions, monkeypatch
):
    # The lease itself stays 30s: only the release can hand it over this fast.
    monkeypatch.setattr(leader, "RENEW_INTERVAL_SECONDS", 0.2)
    a = LeaderLease(pg_sessions, holder="a")
    b = LeaderLease(pg_sessions, holder="b")
    await a.start()
    await b.start()
    try:
        await asyncio.sleep(0.5)
        assert a.is_leader() and not b.is_leader()

        loop = asyncio.get_running_loop()
        released_at = loop.time()
        assert await a.stop() == RELEASED
        await until(b.is_leader, timeout=2)

        # One interval, with room for a slow machine.
        assert loop.time() - released_at < 0.2 + 0.5
        await asyncio.sleep(0.5)
        assert b.is_leader() and not a.is_leader()
        assert (await stored(pg_sessions))[0] == "b"
    finally:
        await b.stop()
        await a.stop()


async def test_a_stop_during_a_renewal_does_not_leave_the_lease_taken(
    pg_sessions, monkeypatch
):
    monkeypatch.setattr(leader, "RENEW_INTERVAL_SECONDS", 0.05)
    a = LeaderLease(pg_sessions, holder="a")
    await a.start()
    gate = Gate()
    monkeypatch.setattr(leader, "acquire_lease", gated(ops.acquire_lease, after=gate))
    await gate.reached()

    assert await asyncio.wait_for(a.stop(), DEFAULT_TIMEOUT) == RELEASED

    gate.open()
    await asyncio.sleep(0.2)
    assert await stored(pg_sessions) is None


# ---------------------------------------------------------------------------
# 8. API requests on a non-leader behave as on the leader
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def non_leader_api(pg_sessions, monkeypatch):
    """The routes of an instance that does not lead: another holds the lease."""
    other = lease_of(pg_sessions, "the-leader")
    assert await other.attempt() == HELD
    this = lease_of(pg_sessions, "this-instance")
    assert await this.attempt() == NOT_HELD

    rec = LeadingFly(this.is_leader)
    pm = PoolManager(rec.svc, MagicMock(), ProxyService(rec.svc), session_factory=pg_sessions)

    checks = []
    real = phases.require_leader

    def spy(is_leader):
        checks.append(is_leader)
        real(is_leader)

    monkeypatch.setattr(phases, "require_leader", spy)

    async def override_get_db():
        async with pg_sessions() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    monkeypatch.setattr(settings, "api_keys", "k")
    monkeypatch.setattr(settings, "admin_token", "admin-secret")
    monkeypatch.setattr(sessions_router, "_pool_manager", pm)
    monkeypatch.setattr(ui, "_pool_manager", pm)
    monkeypatch.setattr(ui, "_machine_svc", rec.svc)
    monkeypatch.setattr(app.state, "worker_lease", this, raising=False)
    app.dependency_overrides[get_db] = override_get_db
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as http:
        http.rec, http.checks, http.lease = rec, checks, this
        yield http
    app.dependency_overrides.clear()


KEY = {"Authorization": "Bearer k"}
ADMIN = {"Authorization": "Bearer admin-secret"}


async def ok(request) -> dict:
    response = await asyncio.wait_for(request, DEFAULT_TIMEOUT)
    assert response.status_code == 200, response.text
    return response.json()


@pytest.mark.parametrize("path", ["hot", "cold"])
async def test_a_non_leader_creates_extends_and_releases_a_session(
    pg_sessions, pg_seed, non_leader_api, path
):
    await pg_seed(make_machine("m1", pool=path))
    api = non_leader_api
    if path == "hot":
        # What the hot claim's read of the machine reports; the release's
        # poll then reads it stopped.
        api.rec.read_states.append("started")

    created = await ok(api.post("/sessions", json={"ttl": 600}, headers=KEY))
    assert await states_of(pg_sessions) == {"m1": "assigned"}
    await ok(api.patch(f"/sessions/{created['id']}/extend", json={"extend_by": 60}, headers=KEY))
    released = await ok(api.delete(f"/sessions/{created['id']}", headers=KEY))

    assert released == {"status": "released", "stop_confirmed": True}
    assert await states_of(pg_sessions) == {"m1": "cold"}
    # A cold path starts its machine; a hot one reads it from Fly once.
    start = (
        ["start_machine", "wait_for_state", "browser_healthy"]
        if path == "cold"
        else ["find_machine"]
    )
    assert api.rec.names == start + [
        "uncordon", "set_metadata", "set_metadata", "cordon", "stop_machine", "find_machine",
    ]
    # Every one of those calls was made by a process that does not lead, and
    # no request handed a leadership check to any helper.
    assert {leading for _, leading in api.rec.calls} == {False}
    assert api.checks and set(api.checks) == {None}
    assert (await stored(pg_sessions))[0] == "the-leader"


async def test_a_non_leader_serves_the_admin_actions_and_pool_stop(
    pg_sessions, pg_seed, non_leader_api
):
    await pg_seed(make_machine("m_hot", pool="hot"), make_machine("m_cold", pool="cold"))
    api = non_leader_api

    await ok(api.post("/api/ui/machines/m_hot/stop", headers=ADMIN))
    await ok(api.post("/api/ui/machines/m_cold/start", headers=ADMIN))

    assert await states_of(pg_sessions) == {"m_hot": "cold", "m_cold": "hot"}
    assert api.rec.names == [
        "cordon", "stop_machine", "find_machine", "start_machine", "wait_for_state",
        "browser_healthy",
    ]
    assert set(api.checks) == {None}

    await ok(api.post("/api/ui/pool/stop", headers=ADMIN))

    assert set((await states_of(pg_sessions)).values()) == {"destroy_queue"}


# ---------------------------------------------------------------------------
# 9. Two processes' worth of loops against one database
# ---------------------------------------------------------------------------


class SharedFly:
    """The one Fly both processes talk to."""

    def __init__(self) -> None:
        self.machines: dict[str, dict] = {}
        self.ids = count(1)

    def add(self, machine_id: str, state: str) -> None:
        self.machines[machine_id] = {"state": state, "created_at": utc_iso()}

    def entry(self, machine_id: str) -> dict | None:
        found = self.machines.get(machine_id)
        if found is None:
            return None
        return fly(machine_id, found["state"], created_at=found["created_at"])


class Process:
    """One control-plane process: its lease, its four worker loops and a Fly
    client of its own that records what it was asked."""

    def __init__(self, name: str, pg_sessions, shared: SharedFly) -> None:
        self.name = name
        self.sessions = pg_sessions
        self.lease = LeaderLease(pg_sessions, holder=name)
        self.calls: list[tuple[str, str | None]] = []
        self.tasks: list[asyncio.Task] = []
        self.svc = svc = MagicMock()

        def method(call_name, answer):
            async def call(*args, **kwargs):
                self.calls.append((call_name, args[0] if args else None))
                return answer(*args, **kwargs)

            setattr(svc, call_name, AsyncMock(side_effect=call))

        def create(**kwargs):
            machine_id = f"m_{name}_{next(shared.ids)}"
            shared.add(machine_id, "started")
            return {"id": machine_id, "private_ip": "fdaa::9"}

        def change(state):
            def apply(machine_id, *args, **kwargs):
                shared.machines[machine_id]["state"] = state

            return apply

        method("create_machine", create)
        method("start_machine", change("started"))
        method("stop_machine", change("stopped"))
        method("destroy_machine", lambda machine_id: shared.machines.pop(machine_id, None))
        method("wait_for_state", lambda *a, **k: True)
        method("find_machine", shared.entry)
        method("list_machines", lambda: [shared.entry(i) for i in shared.machines])
        method("cordon", lambda *a: None)
        method("uncordon", lambda *a: None)
        method("set_metadata", lambda *a: None)
        method("update_machine", lambda *a, **k: None)
        # The browser of a machine started through this client answers.
        method(
            "browser_healthy",
            lambda machine_id, ip: shared.machines.get(machine_id, {}).get("state") == "started",
        )

    def made(self, call_name: str) -> int:
        return sum(1 for n, _ in self.calls if n == call_name)

    async def start(self) -> None:
        await self.lease.start()
        check = self.lease
        proxy = ProxyService(self.svc)
        self.tasks = [
            asyncio.create_task(loop)
            for loop in (
                ttl_enforcer.ttl_enforcer_loop(
                    self.svc, MagicMock(), proxy, self.sessions, leadership=check
                ),
                replenisher.replenisher_loop(self.svc, self.sessions, leadership=check),
                destroy_processor.destroy_processor_loop(
                    self.svc, self.sessions, leadership=check
                ),
                dead_watcher.dead_watcher_loop(self.svc, self.sessions, leadership=check),
            )
        ]

    async def shutdown(self) -> None:
        """In the order the application's lifespan uses."""
        self.lease.stop_admitting()
        tasks, self.tasks = self.tasks, []
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self.lease.stop()


@pytest.fixture
def fast_workers(monkeypatch):
    for module in (replenisher, ttl_enforcer, destroy_processor, dead_watcher):
        monkeypatch.setattr(module, "INTERVAL_SECONDS", 0.05)
    monkeypatch.setattr(replenisher, "RATE_LIMIT_SECONDS", 0.01)
    monkeypatch.setattr(leader, "RENEW_INTERVAL_SECONDS", 0.1)


async def until_stored(check, timeout: float = 8.0) -> None:
    async def poll():
        while not await check():
            await asyncio.sleep(0.02)

    await asyncio.wait_for(poll(), timeout)


async def add_expired_session_and_queued_machine(pg_seed, shared, tag: str) -> None:
    shared.add(f"m_sess_{tag}", "started")
    shared.add(f"m_dead_{tag}", "stopped")
    await pg_seed(
        make_machine(f"m_sess_{tag}", pool="assigned", session_id=f"s_{tag}"),
        expired_session(f"s_{tag}", f"m_sess_{tag}"),
        make_machine(f"m_dead_{tag}", pool="destroy_queue"),
    )


async def test_of_two_processes_only_the_leader_works_and_the_other_takes_over(
    pg_sessions, pg_seed, fast_workers, caplog
):
    shared = SharedFly()
    await configure(pg_sessions, desired_pool_size=4, warm_pool_min=0)
    await add_expired_session_and_queued_machine(pg_seed, shared, "one")
    a = Process("a", pg_sessions, shared)
    b = Process("b", pg_sessions, shared)

    async def settled(size: int, tag: str) -> bool:
        found = await states_of(pg_sessions)
        live = sorted(p for p in found.values() if p != states.DESTROYED)
        return live == ["cold"] * size and found[f"m_dead_{tag}"] == states.DESTROYED

    try:
        await a.start()
        await b.start()
        assert a.lease.is_leader() and not b.lease.is_leader()

        await until_stored(lambda: settled(4, "one"))
        listed = a.made("list_machines")
        await until(lambda: a.made("list_machines") >= listed + 4)

        # a did all of it, once; b, running the same loops, did nothing.
        assert a.made("create_machine") == 3
        assert a.made("destroy_machine") == 1
        assert a.made("cordon") == 1
        assert b.calls == []
        assert not b.lease.is_leader()

        await a.shutdown()
        a_calls = list(a.calls)
        await until(b.lease.is_leader, timeout=3)

        await add_expired_session_and_queued_machine(pg_seed, shared, "two")
        await configure(pg_sessions, desired_pool_size=6)
        await until_stored(lambda: settled(6, "two"))
        await until(lambda: b.made("list_machines") >= 3)

        assert b.made("create_machine") == 1
        assert b.made("destroy_machine") == 1
        assert b.made("cordon") == 1
        assert a.calls == a_calls
        assert (await stored(pg_sessions))[0] == "b"
    finally:
        await a.shutdown()
        await b.shutdown()

    # No row was ever claimed or moved by two actors at once.
    async with pg_sessions() as db:
        created = (
            await db.scalars(
                select(MachineStateTransition.machine_id).where(
                    MachineStateTransition.from_state == "created"
                )
            )
        ).all()
    assert len(created) == len(set(created)) == 4
    assert await stored(pg_sessions) is None
