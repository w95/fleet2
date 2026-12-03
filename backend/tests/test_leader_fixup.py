"""Ticket 06, fixup 1, unit tier: epochs, the back-off after an unconfirmed
write, the bounded clean-up of a lease session, "not held" taking effect at
once, the gated sweep and the lifespan's shutdown on failure.

The same against real Postgres is in tests/pg/test_leadership_fixup.py.
"""

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from sqlalchemy import text, update
from sqlalchemy.exc import DBAPIError

from app import main
from app.db import operations as ops
from app.db.models import Session, WorkerLease
from app.services.proxy_service import ProxyService
from app.workers import dead_watcher, destroy_processor, leader, phases, replenisher, ttl_enforcer
from app.workers.leader import (
    BACKING_OFF,
    HELD,
    NOT_HELD,
    RELEASE_FAILED,
    RELEASED,
    UNKNOWN,
    LeaderLease,
)
from app.workers.phases import NotLeader
from tests.leader_support import FakeClock, Switch, answers, run_cycles
from tests.worker_support import (
    commit,
    file_engine,
    flow_service,
    fly,
    fly_service,
    machine,
    session_row,
    sessions_for,
)

VALID_FOR = leader.LEASE_SECONDS - leader.SAFETY_MARGIN_SECONDS


@pytest_asyncio.fixture
async def factory(tmp_path):
    engine = await file_engine(tmp_path / "fixup.db")
    yield sessions_for(engine)
    await engine.dispose()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


def lease_of(factory, clock, holder="a") -> LeaderLease:
    return LeaderLease(factory, holder=holder, clock=clock)


async def stored(factory):
    async with factory() as db:
        return await ops.read_lease(db, leader.LEASE_NAME)


async def other_takes_the_lease(factory) -> None:
    async with factory() as db:
        await db.execute(
            update(WorkerLease).values(expires_at=ops.utc_now_plus(ops.literal(-1)))
        )
        assert await ops.acquire_lease(db, leader.LEASE_NAME, "b", 30)
        await db.commit()


async def other_leaves(factory) -> None:
    async with factory() as db:
        assert await ops.release_lease(db, leader.LEASE_NAME, "b")
        await db.commit()


class Statements:
    """Stands in for ``leader.acquire_lease``: counts the statements sent and
    does ``before`` around the real one."""

    def __init__(self, monkeypatch) -> None:
        self.sent = 0
        self.before = None
        real = ops.acquire_lease

        async def acquire(db, *args):
            self.sent += 1
            if self.before is not None:
                await self.before(db)
            return await real(db, *args)

        monkeypatch.setattr(leader, "acquire_lease", acquire)


def unconfirmed(factory):
    """Sessions whose commit raises: whether it landed is unknown."""

    def make():
        db = factory()
        db.commit = AsyncMock(side_effect=RuntimeError("connection reset"))
        return db

    return make


async def attempt_unconfirmed(lease: LeaderLease, factory) -> None:
    good = lease._session_factory
    lease._session_factory = unconfirmed(factory)
    assert await lease.attempt() == UNKNOWN
    lease._session_factory = good


def messages(caplog, part: str) -> list[str]:
    return [r.getMessage() for r in caplog.records if part in r.getMessage()]


# ---------------------------------------------------------------------------
# 1. Epochs
# ---------------------------------------------------------------------------


async def test_no_cycle_begins_while_not_leading(factory, clock):
    lease = lease_of(factory, clock)
    assert lease.begin_cycle() is None and lease.epoch == 0

    await lease.attempt()
    assert lease.begin_cycle() is not None
    clock.advance(VALID_FOR)
    assert lease.begin_cycle() is None

    await other_takes_the_lease(factory)
    assert await lease.attempt() == NOT_HELD
    assert lease.begin_cycle() is None


async def test_the_epoch_stays_across_renewals_while_leading(factory, clock):
    lease = lease_of(factory, clock)
    await lease.attempt()
    check = lease.begin_cycle()

    for _ in range(5):
        clock.advance(leader.RENEW_INTERVAL_SECONDS)
        assert await lease.attempt() == HELD

    assert lease.epoch == 1
    assert check()


@pytest.mark.parametrize("past", [0, 100], ids=["at-the-deadline", "long-after"])
async def test_a_lapse_ends_the_cycle_for_good(factory, clock, past):
    lease = lease_of(factory, clock)
    await lease.attempt()
    old = lease.begin_cycle()
    clock.advance(VALID_FOR + past)
    # False from the lapse alone, before any further attempt.
    assert not old()

    assert await lease.attempt() == HELD

    assert lease.epoch == 2
    assert lease.is_leader()
    assert not old()
    assert lease.begin_cycle()()


async def test_a_renewal_answered_after_the_deadline_starts_a_new_epoch(
    factory, clock, monkeypatch
):
    """Leading when it was sent, not leading when it was answered."""
    lease = lease_of(factory, clock)
    await lease.attempt()
    old = lease.begin_cycle()
    clock.advance(VALID_FOR - 1)
    statements = Statements(monkeypatch)

    async def slow(db):
        clock.advance(2)

    statements.before = slow

    assert await lease.attempt() == HELD

    assert lease.is_leader()
    assert lease.epoch == 2
    assert not old()


async def test_losing_the_lease_ends_the_cycle_even_after_taking_it_back(factory, clock):
    lease = lease_of(factory, clock)
    await lease.attempt()
    old = lease.begin_cycle()

    await other_takes_the_lease(factory)
    assert await lease.attempt() == NOT_HELD
    assert not old()
    await other_leaves(factory)
    assert await lease.attempt() == HELD

    assert lease.epoch == 2
    assert not old()
    assert lease.begin_cycle()()


async def test_a_cycles_check_fails_once_shutdown_begins(factory, clock):
    lease = lease_of(factory, clock)
    await lease.attempt()
    check = lease.begin_cycle()

    lease.stop_admitting()

    assert not check()
    assert lease.begin_cycle() is None


LOOPS = {
    "replenisher": (replenisher, "run_once"),
    "ttl_enforcer": (ttl_enforcer, "run_once"),
    "destroy_processor": (destroy_processor, "process_one"),
    "dead_watcher": (dead_watcher, "run_once"),
}


def loop_of(name, factory, leadership):
    svc = flow_service()
    if name == "ttl_enforcer":
        return ttl_enforcer.ttl_enforcer_loop(
            svc, MagicMock(), ProxyService(svc), factory, leadership=leadership
        )
    module, _ = LOOPS[name]
    return getattr(module, f"{name}_loop")(svc, factory, leadership=leadership)


@pytest.mark.parametrize("name", LOOPS)
async def test_a_loop_hands_its_step_the_cycles_own_check(
    factory, clock, monkeypatch, name
):
    lease = lease_of(factory, clock)
    await lease.attempt()
    module, step = LOOPS[name]
    given = []

    async def record(*args, is_leader, **kwargs):
        given.append(is_leader)
        assert is_leader()

    monkeypatch.setattr(module, step, record)

    await run_cycles(monkeypatch, module, loop_of(name, factory, lease))
    clock.advance(VALID_FOR)
    assert await lease.attempt() == HELD

    (check,) = given
    # Leading again, and the old cycle may not go on.
    assert lease.is_leader()
    assert not check()


# ---------------------------------------------------------------------------
# 2. Back-off after an attempt that may have written the row unconfirmed
# ---------------------------------------------------------------------------


def test_the_hold_off_outlasts_a_lease_by_a_call_and_an_interval():
    assert leader.HOLD_OFF_SECONDS == (
        leader.LEASE_SECONDS + leader.LEASE_CALL_SECONDS + leader.RENEW_INTERVAL_SECONDS
    ) == 43


async def test_a_leader_renews_after_an_unconfirmed_write_until_it_lapses(
    factory, clock, monkeypatch
):
    statements = Statements(monkeypatch)
    lease = lease_of(factory, clock)
    await lease.attempt()
    deadline = lease.deadline
    await attempt_unconfirmed(lease, factory)

    # Still within the deadline: it writes as usual.
    clock.advance(leader.RENEW_INTERVAL_SECONDS)
    await attempt_unconfirmed(lease, factory)
    assert statements.sent == 3

    # Lapsed: nothing is written, and the answer says so.
    clock.advance(deadline - clock())
    assert await lease.attempt() == BACKING_OFF
    assert statements.sent == 3
    assert not lease.is_leader()


async def test_a_process_that_never_led_backs_off_too(factory, clock, monkeypatch):
    statements = Statements(monkeypatch)
    lease = lease_of(factory, clock)
    await attempt_unconfirmed(lease, factory)

    assert await lease.attempt() == BACKING_OFF

    assert statements.sent == 1
    assert await stored(factory) is None


async def test_the_back_off_ends_hold_off_seconds_after_the_attempt_ended(
    factory, clock, monkeypatch, caplog
):
    statements = Statements(monkeypatch)

    async def slow(db):
        clock.advance(3)

    statements.before = slow
    lease = lease_of(factory, clock)
    await attempt_unconfirmed(lease, factory)
    ended = clock()
    statements.before = None

    clock.advance(leader.HOLD_OFF_SECONDS - 0.001)
    assert await lease.attempt() == BACKING_OFF
    assert await lease.attempt() == BACKING_OFF
    assert len(messages(caplog, "writes nothing to the lease")) == 1

    clock.now = ended + leader.HOLD_OFF_SECONDS
    assert await lease.attempt() == HELD
    assert statements.sent == 2


async def server_refuses(db):
    await db.execute(text("SELECT * FROM no_such_table"))


async def breaks_before_the_statement(*args):
    raise RuntimeError("connection refused")


async def test_a_statement_the_database_refused_needs_no_back_off(
    factory, clock, monkeypatch
):
    statements = Statements(monkeypatch)
    statements.before = server_refuses
    lease = lease_of(factory, clock)
    assert await lease.attempt() == UNKNOWN
    statements.before = None

    assert await lease.attempt() == HELD


@pytest.mark.parametrize(
    "step", ["set_statement_timeout", "set_idle_in_transaction_timeout"]
)
async def test_a_failure_before_the_statement_needs_no_back_off(
    factory, clock, monkeypatch, step
):
    lease = lease_of(factory, clock)
    with monkeypatch.context() as patch:
        patch.setattr(leader, step, breaks_before_the_statement)
        assert await lease.attempt() == UNKNOWN

    assert await lease.attempt() == HELD


class DriverError(Exception):
    def __init__(self, **attributes) -> None:
        super().__init__("driver error")
        self.__dict__.update(attributes)


@pytest.mark.parametrize(
    "error, refused",
    [
        (DBAPIError("s", {}, DriverError(sqlstate="55P03")), True),
        (DBAPIError("s", {}, DriverError(sqlite_errorcode=1)), True),
        (DBAPIError("s", {}, DriverError(sqlstate="57P01"), connection_invalidated=True), False),
        (DBAPIError("s", {}, DriverError()), False),
        (DriverError(sqlstate="55P03"), False),
        (TimeoutError(), False),
        (asyncio.CancelledError(), False),
    ],
    ids=["sqlstate", "sqlite", "connection-lost", "no-code", "not-dbapi", "timeout", "cancelled"],
)
def test_only_an_error_the_database_reported_says_nothing_was_written(error, refused):
    assert leader._refused_by_server(error) is refused


@pytest.mark.parametrize("how", ["cancelled", "timed-out"])
async def test_a_statement_cut_off_in_flight_counts_as_maybe_written(
    factory, clock, monkeypatch, how
):
    statements = Statements(monkeypatch)
    in_flight = asyncio.Event()

    async def hang(db):
        in_flight.set()
        await asyncio.Event().wait()

    statements.before = hang
    if how == "timed-out":
        monkeypatch.setattr(leader, "LEASE_CALL_SECONDS", 0.2)
    lease = lease_of(factory, clock)
    attempt = asyncio.create_task(lease.attempt())
    await asyncio.wait_for(in_flight.wait(), 2)
    if how == "cancelled":
        attempt.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(attempt, 2)
    else:
        assert await asyncio.wait_for(attempt, 2) == UNKNOWN
    statements.before = None

    assert await lease.attempt() == BACKING_OFF
    assert statements.sent == 1


async def test_a_confirmed_held_clears_the_back_off(factory, clock):
    lease = lease_of(factory, clock)
    await lease.attempt()
    await attempt_unconfirmed(lease, factory)
    assert await lease.attempt() == HELD

    clock.advance(VALID_FOR)

    assert await lease.attempt() == HELD


async def test_a_confirmed_not_held_clears_the_back_off(factory, clock):
    lease = lease_of(factory, clock)
    await lease.attempt()
    await attempt_unconfirmed(lease, factory)
    await other_takes_the_lease(factory)
    assert await lease.attempt() == NOT_HELD

    # Not leading now: it would back off if the old attempt still counted.
    assert await lease.attempt() == NOT_HELD
    await other_leaves(factory)
    assert await lease.attempt() == HELD


@pytest.mark.parametrize("answer", ["held", "not_held"])
async def test_an_answer_whose_clean_up_fails_needs_no_back_off(factory, clock, answer):
    lease = lease_of(factory, clock)
    if answer == "not_held":
        async with factory() as db:
            await ops.acquire_lease(db, leader.LEASE_NAME, "b", 30)
            await db.commit()

    def close_and_rollback_fail():
        db = factory()
        real_close = db.close

        async def close():
            await real_close()
            raise RuntimeError("connection dropped")

        db.close = close
        db.rollback = AsyncMock(side_effect=RuntimeError("connection dropped"))
        return db

    lease._session_factory = close_and_rollback_fail

    assert await lease.attempt() == answer
    assert lease._maybe_wrote_at is None


async def test_the_renewal_loop_keeps_its_spacing_while_backing_off(
    factory, clock, monkeypatch
):
    slept: list[float] = []
    enough = asyncio.Event()

    async def sleep(seconds, *args):
        slept.append(seconds)
        if len(slept) == 6:
            enough.set()
            await asyncio.Event().wait()
        clock.advance(seconds)
        await asyncio.sleep(0)

    monkeypatch.setattr(
        leader, "asyncio", SimpleNamespace(**{**vars(asyncio), "sleep": sleep})
    )
    statements = Statements(monkeypatch)
    lease = LeaderLease(unconfirmed(factory), holder="a", clock=clock)

    await lease.start()
    await asyncio.wait_for(enough.wait(), 2)
    await lease.stop()

    # The first attempt, then, at one an interval, those past the hold-off.
    interval = leader.RENEW_INTERVAL_SECONDS
    assert slept == [interval] * 6
    assert statements.sent == 2  # at 0s and at 50s, the first interval past 43s


# ---------------------------------------------------------------------------
# 3. The clean-up of a lease session is bounded
# ---------------------------------------------------------------------------


class Stalls:
    """Sessions whose close stalls. The stall ignores cancellation, as
    SQLAlchemy's shielded close does, and ends only when ``release`` is set:
    by the test, or by ``terminate`` when ``terminable``."""

    def __init__(self, factory, *, terminable=False, delay=None) -> None:
        self.factory = factory
        self.terminable = terminable
        self.delay = delay  # a slow close that does end
        self.release = asyncio.Event()
        self.terminated = 0
        self.terminated_at: float | None = None
        self.closed = 0
        # What happened, in order.
        self.events: list[str] = []

    def terminate(self) -> None:
        self.terminated += 1
        self.terminated_at = asyncio.get_running_loop().time()
        self.events.append("terminate")
        self.release.set()

    async def _stall(self) -> None:
        if self.delay is not None:
            await asyncio.sleep(self.delay)
            return
        while not self.release.is_set():
            try:
                await self.release.wait()
            except asyncio.CancelledError:
                pass

    def __call__(self):
        db = self.factory()
        real_close, real_connection = db.close, db.connection

        async def close():
            self.events.append("close")
            await self._stall()
            await real_close()
            self.closed += 1

        async def connection(*args, **kwargs):
            await real_connection(*args, **kwargs)
            driver = SimpleNamespace(terminate=self.terminate) if self.terminable else None

            async def get_raw_connection():
                return SimpleNamespace(driver_connection=driver)

            return SimpleNamespace(get_raw_connection=get_raw_connection)

        db.close, db.connection = close, connection
        return db


@pytest_asyncio.fixture
async def stalls(factory):
    made: list[Stalls] = []

    def make(**kwargs) -> Stalls:
        made.append(Stalls(factory, **kwargs))
        return made[-1]

    yield make
    for one in made:
        one.release.set()
    await asyncio.sleep(0.05)


BUDGET = 0.5
SLACK = 0.3


@pytest.fixture
def short_budgets(monkeypatch):
    monkeypatch.setattr(leader, "LEASE_CALL_SECONDS", BUDGET)
    monkeypatch.setattr(leader, "RELEASE_CALL_SECONDS", BUDGET)
    monkeypatch.setattr(leader, "SHUTDOWN_CLOSE_WAIT_SECONDS", 0.3)


async def timed(awaitable, limit: float = 3.0):
    """(result, seconds). Fails, rather than hangs, past ``limit``."""
    loop = asyncio.get_running_loop()
    started = loop.time()
    task = asyncio.ensure_future(awaitable)
    done, _ = await asyncio.wait({task}, timeout=limit)
    assert done, f"still running after {limit}s"
    return task.result(), loop.time() - started


@pytest.mark.parametrize("terminable", [False, True], ids=["never-ends", "ends-on-terminate"])
async def test_an_attempt_whose_close_stalls_returns_within_its_budget(
    clock, stalls, short_budgets, terminable
):
    sessions = stalls(terminable=terminable)
    lease = LeaderLease(sessions, holder="a", clock=clock)

    started = asyncio.get_running_loop().time()

    outcome, took = await timed(lease.attempt())

    # The commit had been confirmed: the answer stands.
    assert outcome == HELD
    assert took < BUDGET + SLACK
    if terminable:
        assert sessions.events == ["close", "terminate"]
        # Only once the close had had its window: the budget less a quarter
        # of the reserve, which is half of a budget this short.
        assert sessions.terminated_at - started >= BUDGET - BUDGET / 8 - 0.02
        # The terminated close was waited for, not left running.
        assert sessions.closed == 1 and not lease._closing
    else:
        assert sessions.terminated == 0
        assert len(lease._closing) == 1


async def test_a_terminated_close_is_awaited_before_the_attempt_returns(
    clock, stalls, short_budgets
):
    sessions = stalls(terminable=True)
    lease = LeaderLease(sessions, holder="a", clock=clock)

    # Awaited here, not as a task: nothing else runs between the return and
    # the assertions.
    assert await lease.attempt() == HELD

    assert sessions.terminated == 1
    assert sessions.closed == 1


async def test_a_close_that_ends_in_time_is_not_terminated(
    clock, stalls, short_budgets, caplog
):
    sessions = stalls(terminable=True, delay=0.05)
    lease = LeaderLease(sessions, holder="a", clock=clock)

    assert await lease.attempt() == HELD

    assert sessions.terminated == 0 and sessions.closed == 1
    assert not lease._closing
    assert "overran" not in caplog.text


@pytest.mark.parametrize("by", ["cancel", "stop"])
async def test_a_cancellation_while_the_close_stalls_terminates_the_connection(
    factory, clock, stalls, monkeypatch, by
):
    sessions = stalls(terminable=True)
    if by == "cancel":
        lease = LeaderLease(sessions, holder="a", clock=clock)
        attempt = asyncio.create_task(lease.attempt())
    else:
        # The renewer's attempt, cancelled by stop().
        monkeypatch.setattr(leader, "RENEW_INTERVAL_SECONDS", 0.01)
        lease = LeaderLease(factory, holder="a")
        await lease.start()
        lease._session_factory = sessions

    async def closing():
        while "close" not in sessions.events:
            await asyncio.sleep(0.005)

    await asyncio.wait_for(closing(), 2)
    assert sessions.terminated == 0
    if by == "cancel":
        attempt.cancel()
        done, _ = await asyncio.wait({attempt}, timeout=1)
        assert done and attempt.cancelled()
    else:
        lease._session_factory = factory
        await timed(lease.stop(), limit=1)

    # Long before the close's own window (seconds away) ran out.
    assert sessions.terminated == 1
    await asyncio.sleep(0.05)
    assert sessions.closed == 1 and not lease._closing


def hanging_statement(monkeypatch, events: list[str], name="acquire_lease"):
    """The lease statement never answers. Returns an event set once it is in
    flight; its cancellation is recorded in ``events``."""
    in_flight = asyncio.Event()

    async def hang(*args):
        in_flight.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            events.append("cancel")
            raise

    monkeypatch.setattr(leader, name, hang)
    return in_flight


@pytest.mark.parametrize("operation", ["attempt", "_release"])
async def test_overrun_statements_are_terminated_then_cancelled_then_closed(
    clock, stalls, short_budgets, monkeypatch, caplog, operation
):
    sessions = stalls(terminable=True, delay=0.01)
    name = "acquire_lease" if operation == "attempt" else "release_lease"
    hanging_statement(monkeypatch, sessions.events, name)
    lease = LeaderLease(sessions, holder="a", clock=clock)

    outcome, took = await timed(getattr(lease, operation)())

    assert outcome == (UNKNOWN if operation == "attempt" else RELEASE_FAILED)
    assert sessions.events == ["terminate", "cancel", "close"]
    assert took < BUDGET + SLACK
    assert sessions.closed == 1 and not lease._closing
    assert "lease statements ran out of their budget" in caplog.text


async def test_a_cancelled_attempt_terminates_before_it_cancels_its_statement(
    clock, stalls, monkeypatch
):
    sessions = stalls(terminable=True, delay=0.01)
    in_flight = hanging_statement(monkeypatch, sessions.events)
    lease = LeaderLease(sessions, holder="a", clock=clock)
    attempt = asyncio.create_task(lease.attempt())
    await asyncio.wait_for(in_flight.wait(), 2)

    attempt.cancel()
    done, _ = await asyncio.wait({attempt}, timeout=1)

    assert done and attempt.cancelled()
    assert sessions.events == ["terminate", "cancel", "close"]
    assert sessions.closed == 1


async def test_statements_that_ignore_termination_are_left_to_finish(
    clock, stalls, short_budgets, monkeypatch, caplog
):
    sessions = stalls(delay=0.01)  # no driver connection to terminate
    finish = asyncio.Event()

    async def immovable(*args):
        while not finish.is_set():
            try:
                await finish.wait()
            except asyncio.CancelledError:
                pass
        raise RuntimeError("finished at last")

    monkeypatch.setattr(leader, "acquire_lease", immovable)
    lease = LeaderLease(sessions, holder="a", clock=clock)

    try:
        outcome, took = await timed(lease.attempt())

        assert outcome == UNKNOWN
        assert took < BUDGET + SLACK
        # Not closed under the statements that still use it.
        assert sessions.events == [] and len(lease._closing) == 1
        assert "left to finish on its own" in caplog.text
    finally:
        finish.set()
    await asyncio.wait_for(asyncio.gather(*lease._closing), 2)
    assert sessions.closed == 1


@pytest.mark.parametrize("stuck", ["rollback", "close"])
async def test_a_not_held_attempt_with_a_stalled_clean_up_returns_in_budget(
    factory, clock, stalls, short_budgets, stuck
):
    async with factory() as db:
        await ops.acquire_lease(db, leader.LEASE_NAME, "b", 30)
        await db.commit()
    if stuck == "close":
        make = stalls()
    else:

        def make():
            db = factory()

            async def rollback():
                await asyncio.sleep(30)

            db.rollback = rollback
            return db

    lease = LeaderLease(make, holder="a", clock=clock)

    outcome, took = await timed(lease.attempt())

    assert outcome == NOT_HELD
    assert took < BUDGET + SLACK


async def test_start_is_not_held_by_a_stalled_close(clock, stalls, short_budgets):
    lease = LeaderLease(stalls(), holder="a", clock=clock)

    _, took = await timed(lease.start())

    assert took < BUDGET + SLACK
    assert lease.is_leader()
    await timed(lease.stop())


async def test_stop_returns_within_its_bounds_when_the_release_close_stalls(
    factory, clock, stalls, short_budgets
):
    lease = lease_of(factory, clock)
    await lease.attempt()
    lease._session_factory = stalls()

    outcome, took = await timed(lease.stop())

    assert outcome == RELEASED
    assert took < BUDGET + leader.SHUTDOWN_CLOSE_WAIT_SECONDS + SLACK


async def test_stop_gives_a_close_left_running_a_moment_to_finish(
    factory, clock, stalls, short_budgets
):
    sessions = stalls()
    lease = LeaderLease(sessions, holder="a", clock=clock)
    await timed(lease.attempt())
    assert len(lease._closing) == 1
    lease._session_factory = factory
    asyncio.get_running_loop().call_later(0.1, sessions.release.set)

    await timed(lease.stop())

    assert sessions.closed == 1 and not lease._closing


async def test_a_release_whose_statement_hangs_returns_in_budget(
    factory, clock, stalls, short_budgets, monkeypatch
):
    async def hang(*args):
        await asyncio.sleep(30)

    monkeypatch.setattr(leader, "release_lease", hang)
    lease = LeaderLease(stalls(), holder="a", clock=clock)

    outcome, took = await timed(lease.stop())

    assert outcome == RELEASE_FAILED
    assert took < BUDGET + leader.SHUTDOWN_CLOSE_WAIT_SECONDS + SLACK


# --- The lifespan ---


def fake_app():
    return SimpleNamespace(state=SimpleNamespace())


class Workers:
    """The four loops replaced by ones that only wait; what happened to
    them."""

    NAMES = (
        "ttl_enforcer_loop", "replenisher_loop",
        "destroy_processor_loop", "dead_watcher_loop",
    )

    def __init__(self, monkeypatch, lease) -> None:
        self.order: list[str] = []
        for name in self.NAMES:
            monkeypatch.setattr(main, name, self._loop)
        monkeypatch.setattr(main, "LeaderLease", lambda: lease)
        self.dispose = AsyncMock()
        monkeypatch.setattr(main, "engine", SimpleNamespace(dispose=self.dispose))
        monkeypatch.setattr(main.sessions, "set_pool_manager", lambda pm: None)
        monkeypatch.setattr(main.ui, "set_services", lambda *a: None)
        self.lease = lease
        real_stop = lease.stop

        async def stop():
            self.order.append("lease stop")
            return await real_stop()

        lease.stop = stop

    async def _loop(self, *args, leadership):
        self.order.append("started")
        try:
            await asyncio.Event().wait()
        finally:
            # Admission has stopped before any worker is cancelled.
            self.order.append(f"cancelled, leading={leadership.is_leader()}")
            await asyncio.sleep(0.01)
            self.order.append("joined")


async def test_the_lifespan_completes_its_shutdown_when_closes_stall(
    clock, stalls, short_budgets, monkeypatch
):
    lease = LeaderLease(stalls(), holder="a", clock=clock)
    workers = Workers(monkeypatch, lease)

    async def run():
        async with main.lifespan(fake_app()):
            await asyncio.sleep(0.01)

    _, took = await timed(run(), limit=5)

    assert took < 2 * BUDGET + leader.SHUTDOWN_CLOSE_WAIT_SECONDS + 2 * SLACK
    assert workers.order[-1] == "lease stop"
    workers.dispose.assert_awaited_once()


# ---------------------------------------------------------------------------
# 4. "Not held" first, the sweep, the lifespan, the private release
# ---------------------------------------------------------------------------


async def test_not_held_ends_leadership_before_the_rollback_even_if_cancelled(
    factory, clock
):
    lease = lease_of(factory, clock)
    await lease.attempt()
    await other_takes_the_lease(factory)
    rolling_back = asyncio.Event()

    def stuck_rollback():
        db = factory()

        async def rollback():
            rolling_back.set()
            await asyncio.Event().wait()

        db.rollback = rollback
        return db

    lease._session_factory = stuck_rollback
    attempt = asyncio.create_task(lease.attempt())
    await asyncio.wait_for(rolling_back.wait(), 2)

    # Already over while the transaction is being ended.
    assert lease.deadline == float("-inf")
    assert not lease.is_leader()
    attempt.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(attempt, 2)

    assert lease.deadline == float("-inf")
    assert not lease.is_leader()


def unbound(session_id: str) -> Session:
    return Session(id=session_id, machine_id=None, status="live", ttl=600)


async def two_unbound(factory) -> None:
    await commit(factory, unbound("s1"), unbound("s2"))


async def statuses(factory) -> list[str]:
    return sorted([(await session_row(factory, s)).status for s in ("s1", "s2")])


async def test_the_sweep_reads_nothing_when_not_leader(factory):
    await two_unbound(factory)
    opened = MagicMock(side_effect=factory)

    with pytest.raises(NotLeader):
        await dead_watcher.sweep_unbound_sessions(opened, is_leader=lambda: False)

    opened.assert_not_called()
    assert await statuses(factory) == ["live", "live"]


async def test_the_sweep_ends_no_more_once_the_check_fails(factory):
    await two_unbound(factory)

    with pytest.raises(NotLeader):
        # Before the read, before the first session, before the second.
        await dead_watcher.sweep_unbound_sessions(
            factory, is_leader=answers(True, True, False)
        )

    assert await statuses(factory) == ["live", "lost"]


async def test_the_sweep_with_no_check_ends_them_all(factory):
    await two_unbound(factory)

    assert sorted(await dead_watcher.sweep_unbound_sessions(factory)) == ["s1", "s2"]


async def test_a_pass_gates_its_sweep_and_does_not_log_it_as_failed(factory, caplog):
    await two_unbound(factory)
    svc = fly_service()

    with pytest.raises(NotLeader):
        await dead_watcher.run_once(svc, factory, is_leader=lambda: False)

    assert await statuses(factory) == ["live", "live"]
    assert not messages(caplog, "Sweep of unbound live sessions failed")


async def test_the_snapshot_is_not_read_when_not_leader(factory, monkeypatch):
    await commit(factory, machine("m1", "hot"))
    snapshot = AsyncMock(return_value=([], datetime.utcnow()))
    monkeypatch.setattr(dead_watcher, "take_snapshot", snapshot)
    svc = fly_service()

    with pytest.raises(NotLeader):
        # Passes the sweep's read (no sessions), fails before the snapshot.
        await dead_watcher.run_once(svc, factory, is_leader=answers(True, False))

    snapshot.assert_not_called()


async def test_a_queued_orphan_job_does_not_even_read_the_database(factory):
    orphan = fly("m_orphan", "started", name="browser-orphan")
    opened = MagicMock(side_effect=factory)

    with pytest.raises(NotLeader):
        await dead_watcher.adopt_if_confirmed(
            opened, fly_service([orphan]), orphan, set(), datetime.now(timezone.utc),
            is_leader=lambda: False,
        )

    opened.assert_not_called()


async def test_jobs_stopped_by_lost_leadership_are_logged_once_per_pass(caplog):
    caplog.set_level(logging.INFO, logger=phases.__name__)

    async def stopped():
        raise NotLeader()

    await phases.run_bounded([(f"m{i}", stopped) for i in range(6)])

    assert len(messages(caplog, "not the worker leader")) == 1


# --- The lifespan on failure ---


SHUT_DOWN = (
    ["cancelled, leading=False"] * 4 + ["joined"] * 4 + ["lease stop"]
)


async def assert_shut_down(workers: Workers, factory) -> None:
    assert sorted(workers.order[-9:-1]) == sorted(SHUT_DOWN[:-1])
    assert workers.order[-1] == "lease stop"
    assert not workers.lease.is_leader()
    assert workers.lease._task is None
    assert await stored(factory) is None
    workers.dispose.assert_awaited_once()


async def test_an_exception_thrown_through_the_lifespan_still_shuts_down(
    factory, clock, monkeypatch
):
    workers = Workers(monkeypatch, lease_of(factory, clock))
    context = main.lifespan(fake_app())
    await context.__aenter__()
    await asyncio.sleep(0.01)
    renewer = workers.lease._task

    with pytest.raises(RuntimeError, match="thrown in"):
        error = RuntimeError("thrown in")
        if not await context.__aexit__(RuntimeError, error, None):
            raise error

    await assert_shut_down(workers, factory)
    assert renewer.done()
    assert not [t for t in asyncio.all_tasks() if t.get_name() == "worker_lease"]
    # A healthy contender is not refused.
    assert await lease_of(factory, FakeClock(), "b").attempt() == HELD


async def test_a_failure_after_the_workers_started_still_shuts_down(
    factory, clock, monkeypatch
):
    workers = Workers(monkeypatch, lease_of(factory, clock))
    real = main.logger.info

    def info(message, *args, **kwargs):
        if message.startswith("Background workers started"):
            raise RuntimeError("startup failed")
        real(message, *args, **kwargs)

    monkeypatch.setattr(main.logger, "info", info)
    started = asyncio.Event()
    real_start = workers.lease.start

    async def start():
        await real_start()
        started.set()

    workers.lease.start = start

    with pytest.raises(RuntimeError, match="startup failed"):
        async with main.lifespan(fake_app()):
            pytest.fail("startup should have failed")

    # The workers never ran: they were cancelled before their first step.
    assert started.is_set()
    assert workers.order == ["lease stop"]
    assert workers.lease._task is None
    assert await stored(factory) is None
    others = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
    assert not [t for t in others if not t.done() and "_loop" in repr(t.get_coro())]


async def test_a_failure_right_after_the_lease_started_releases_it(
    factory, clock, monkeypatch
):
    workers = Workers(monkeypatch, lease_of(factory, clock))

    def broken(*args, **kwargs):
        raise RuntimeError("no loop")

    monkeypatch.setattr(main, "ttl_enforcer_loop", broken)

    with pytest.raises(RuntimeError, match="no loop"):
        async with main.lifespan(fake_app()):
            pytest.fail("startup should have failed")

    assert workers.order == ["lease stop"]
    assert workers.lease._task is None
    assert await stored(factory) is None


@pytest.mark.parametrize(
    "failing", ["replenisher_loop", "destroy_processor_loop", "dead_watcher_loop"]
)
async def test_the_workers_created_before_one_that_fails_are_cancelled(
    factory, clock, monkeypatch, failing
):
    workers = Workers(monkeypatch, lease_of(factory, clock))

    def broken(*args, **kwargs):
        raise RuntimeError("no loop")

    monkeypatch.setattr(main, failing, broken)

    with pytest.raises(RuntimeError, match="no loop"):
        async with main.lifespan(fake_app()):
            pytest.fail("startup should have failed")

    names = {"ttl_enforcer", "replenisher", "destroy_processor", "dead_watcher"}
    left = [t for t in asyncio.all_tasks() if t.get_name() in names and not t.done()]
    for task in left:
        task.cancel()
    assert left == []
    assert workers.order == ["lease stop"]


def test_the_workers_and_the_release_are_private():
    assert not hasattr(main, "_background_tasks")
    assert not hasattr(LeaderLease, "release")
