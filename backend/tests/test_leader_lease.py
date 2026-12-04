"""The worker lease, unit tier: the local deadline, the three outcomes of an
attempt and of a release, holder IDs, the lease statements on SQLite and the
application's start and shutdown order.

The lease against real Postgres, with contending connections and lock waits,
is in tests/pg/test_leadership.py.
"""

import asyncio
import logging
import socket
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from sqlalchemy import update

from app import main
from app.db import engine as db_engine
from app.db import operations as ops
from app.db.models import WorkerLease
from app.workers import leader
from app.workers.leader import (
    HELD,
    NOT_HELD,
    NOT_RELEASED,
    RELEASE_FAILED,
    RELEASED,
    UNKNOWN,
    LeaderLease,
    make_holder_id,
)
from tests.leader_support import FakeClock
from tests.worker_support import file_engine, sessions_for

VALID_FOR = leader.LEASE_SECONDS - leader.SAFETY_MARGIN_SECONDS


@pytest_asyncio.fixture
async def factory(tmp_path):
    engine = await file_engine(tmp_path / "lease.db")
    yield sessions_for(engine)
    await engine.dispose()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


def lease_of(factory, holder="a", clock=None) -> LeaderLease:
    return LeaderLease(factory, holder=holder, clock=clock or FakeClock())


async def stored(factory) -> tuple[str, object] | None:
    async with factory() as db:
        return await ops.read_lease(db, leader.LEASE_NAME)


async def take(factory, holder: str, seconds: int = 30) -> bool:
    async with factory() as db:
        held = await ops.acquire_lease(db, leader.LEASE_NAME, holder, seconds)
        await db.commit()
    return held


async def expire(factory) -> None:
    async with factory() as db:
        await db.execute(
            update(WorkerLease).values(expires_at=ops.utc_now_plus(ops.literal(-1)))
        )
        await db.commit()


def failing_acquire(monkeypatch, error=None):
    async def acquire(*args, **kwargs):
        raise error or RuntimeError("connection reset")

    monkeypatch.setattr(leader, "acquire_lease", acquire)


# --- Constants ---


def test_the_lease_timing_is_what_the_ticket_asks():
    assert leader.LEASE_SECONDS == 30
    assert leader.RENEW_INTERVAL_SECONDS == 10
    assert leader.SAFETY_MARGIN_SECONDS == 5
    assert leader.LEASE_NAME == "workers"


# --- The local deadline ---


async def test_before_any_attempt_the_process_does_not_lead(factory, clock):
    lease = lease_of(factory, clock=clock)

    assert not lease.is_leader()
    assert lease.deadline == float("-inf")


async def test_the_deadline_is_the_start_of_the_attempt_plus_lease_minus_margin(
    factory, clock
):
    lease = lease_of(factory, clock=clock)
    began = clock()

    assert await lease.attempt() == HELD

    assert lease.deadline == began + VALID_FOR == began + 25


async def test_a_process_leads_until_its_deadline_and_not_at_it(factory, clock):
    lease = lease_of(factory, clock=clock)
    await lease.attempt()

    assert lease.is_leader()
    clock.advance(VALID_FOR - 0.001)
    assert lease.is_leader()
    clock.advance(0.001)
    assert not lease.is_leader()
    clock.advance(1000)
    assert not lease.is_leader()


async def test_is_leader_does_no_io(factory, clock):
    lease = lease_of(factory, clock=clock)
    await lease.attempt()
    lease._session_factory = MagicMock(side_effect=AssertionError("is_leader read the database"))

    assert lease.is_leader()
    lease._session_factory.assert_not_called()


async def test_a_renewal_moves_the_deadline_forward_from_its_own_start(factory, clock):
    lease = lease_of(factory, clock=clock)
    await lease.attempt()
    clock.advance(10)

    assert await lease.attempt() == HELD

    assert lease.deadline == clock() + VALID_FOR


async def test_a_slow_connection_checkout_counts_against_the_lease(factory, clock):
    """The instant is taken before the connection is checked out."""

    def slow_factory():
        clock.advance(8)
        return factory()

    lease = LeaderLease(slow_factory, holder="a", clock=clock)
    began = clock()

    assert await lease.attempt() == HELD

    assert lease.deadline == began + VALID_FOR


async def test_an_answer_slower_than_the_lease_leaves_the_process_not_leading(
    factory, clock, monkeypatch, caplog
):
    real = ops.acquire_lease

    async def slow(*args):
        held = await real(*args)
        clock.advance(VALID_FOR + 1)
        return held

    monkeypatch.setattr(leader, "acquire_lease", slow)
    lease = lease_of(factory, clock=clock)
    caplog.set_level(logging.INFO, logger=leader.__name__)

    assert await lease.attempt() == HELD

    assert not lease.is_leader()
    assert "leadership gained" not in caplog.text


@pytest.mark.parametrize("held_before", [True, False], ids=["leader", "follower"])
async def test_a_failed_attempt_leaves_the_deadline_unchanged(
    factory, clock, monkeypatch, held_before
):
    lease = lease_of(factory, clock=clock)
    if held_before:
        await lease.attempt()
    deadline = lease.deadline
    clock.advance(10)
    failing_acquire(monkeypatch)

    assert await lease.attempt() == UNKNOWN

    assert lease.deadline == deadline
    assert lease.is_leader() is held_before
    clock.advance(VALID_FOR - 10)
    assert not lease.is_leader()


async def test_a_success_after_failures_restores_leadership(factory, clock, monkeypatch):
    lease = lease_of(factory, clock=clock)
    await lease.attempt()
    with monkeypatch.context() as patch:
        failing_acquire(patch)
        clock.advance(VALID_FOR + 1)
        await lease.attempt()
    assert not lease.is_leader()
    clock.advance(leader.HOLD_OFF_SECONDS)

    assert await lease.attempt() == HELD

    assert lease.is_leader()


async def test_a_commit_that_does_not_confirm_is_unknown(factory, clock):
    lease = lease_of(factory, clock=clock)
    await lease.attempt()
    deadline = lease.deadline
    clock.advance(10)

    def no_commit():
        db = factory()
        db.commit = AsyncMock(side_effect=RuntimeError("connection reset"))
        return db

    lease._session_factory = no_commit

    assert await lease.attempt() == UNKNOWN
    assert lease.deadline == deadline


async def test_another_holder_ends_leadership_at_once(factory, clock):
    lease = lease_of(factory, clock=clock)
    await lease.attempt()
    await expire(factory)
    assert await take(factory, "b")

    assert await lease.attempt() == NOT_HELD

    assert not lease.is_leader()
    assert lease.deadline == float("-inf")
    assert (await stored(factory))[0] == "b"


async def test_not_held_stands_when_ending_its_transaction_fails(factory, clock):
    lease = lease_of(factory, clock=clock)
    await lease.attempt()
    await expire(factory)
    await take(factory, "b")

    def no_rollback():
        db = factory()
        real = db.rollback

        async def rollback():
            await real()
            raise RuntimeError("connection dropped")

        db.rollback = rollback
        return db

    lease._session_factory = no_rollback

    assert await lease.attempt() == NOT_HELD
    assert not lease.is_leader()


async def test_held_stands_when_closing_the_session_fails(factory, clock):
    def close_fails():
        db = factory()
        real = db.close

        async def close():
            await real()
            raise RuntimeError("connection dropped")

        db.close = close
        return db

    lease = LeaderLease(close_fails, holder="a", clock=clock)

    assert await lease.attempt() == HELD
    assert lease.is_leader()


async def test_an_attempt_that_hangs_is_abandoned(factory, clock, monkeypatch):
    monkeypatch.setattr(leader, "LEASE_CALL_SECONDS", 0.05)

    async def hang(*args):
        await asyncio.sleep(30)

    monkeypatch.setattr(leader, "acquire_lease", hang)
    lease = lease_of(factory, clock=clock)

    assert await asyncio.wait_for(lease.attempt(), 2) == UNKNOWN
    assert not lease.is_leader()


async def test_the_default_session_factory_is_the_applications_at_each_attempt(
    factory, monkeypatch
):
    lease = LeaderLease(holder="a", clock=FakeClock())
    monkeypatch.setattr(db_engine, "async_session_factory", factory)

    assert await lease.attempt() == HELD
    assert (await stored(factory))[0] == "a"


# --- Logging ---


async def test_leadership_gained_and_lost_are_logged_once_with_the_holder(
    factory, clock, monkeypatch, caplog
):
    caplog.set_level(logging.INFO, logger=leader.__name__)
    lease = lease_of(factory, holder="holder-1", clock=clock)

    def lines(what):
        return [r.getMessage() for r in caplog.records if what in r.getMessage()]

    await lease.attempt()
    await lease.attempt()
    assert len(lines("leadership gained by holder-1")) == 1
    assert lines("leadership lost") == []

    await expire(factory)
    await take(factory, "b")
    await lease.attempt()
    await lease.attempt()
    assert len(lines("leadership lost by holder-1")) == 1


async def test_a_deadline_that_passes_is_logged_as_lost(factory, clock, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger=leader.__name__)
    lease = lease_of(factory, holder="holder-1", clock=clock)
    await lease.attempt()
    failing_acquire(monkeypatch)
    clock.advance(VALID_FOR)

    await lease.attempt()

    assert "leadership lost by holder-1" in caplog.text


# --- Start, stop and release ---


async def test_start_makes_the_first_attempt_before_it_returns(factory):
    lease = lease_of(factory)

    await lease.start()
    try:
        assert lease.is_leader()
    finally:
        await lease.stop()


async def test_start_returns_when_the_first_attempt_fails(factory, monkeypatch):
    failing_acquire(monkeypatch)
    lease = lease_of(factory)

    await lease.start()
    try:
        assert not lease.is_leader()
        assert lease._task is not None
    finally:
        await lease.stop()


async def test_the_renewal_task_keeps_attempting_and_stop_ends_it(factory, monkeypatch):
    monkeypatch.setattr(leader, "RENEW_INTERVAL_SECONDS", 0.01)
    attempts = []
    third_done = asyncio.Event()
    real = ops.acquire_lease

    async def counted(*args):
        attempts.append(1)
        result = await real(*args)
        if len(attempts) == 3:
            # Stop between attempts, not during one: a stop that cancels an
            # attempt in flight is a separate case (the release may then run
            # out of its budget on SQLite, whose cancelled transaction cannot
            # be cut off the way asyncpg's can, and the lease just expires).
            monkeypatch.setattr(leader, "RENEW_INTERVAL_SECONDS", 60)
            third_done.set()
        return result

    monkeypatch.setattr(leader, "acquire_lease", counted)
    lease = LeaderLease(factory, holder="a")

    await lease.start()
    await asyncio.wait_for(third_done.wait(), 2)
    await asyncio.sleep(0.02)  # the task is now waiting out the long interval
    task = lease._task
    await lease.stop()
    assert task.done()
    made = len(attempts)
    await asyncio.sleep(0.05)
    assert len(attempts) == made
    assert await stored(factory) is None


async def test_attempts_are_spaced_one_interval_from_the_start_of_the_last(
    factory, clock, monkeypatch
):
    """Every process attempts once per ``RENEW_INTERVAL_SECONDS``, counted
    from the start of the previous attempt, so a slow attempt does not
    stretch the interval (and a non-leader takes over within one)."""
    began: list[float] = []
    slept: list[float] = []
    real = ops.acquire_lease

    async def slow(*args):
        began.append(clock())
        clock.advance(3)  # each statement takes three seconds to answer
        return await real(*args)

    third_sleep = asyncio.Event()

    async def sleep(seconds, *args):
        slept.append(seconds)
        if len(slept) == 3:
            # Three attempts have ended: hold here until stopped.
            third_sleep.set()
            await asyncio.Event().wait()
        clock.advance(seconds)
        await asyncio.sleep(0)

    monkeypatch.setattr(leader, "acquire_lease", slow)
    monkeypatch.setattr(
        leader, "asyncio", SimpleNamespace(**{**vars(asyncio), "sleep": sleep})
    )
    lease = lease_of(factory, clock=clock)

    await lease.start()
    await asyncio.wait_for(third_sleep.wait(), 2)
    assert await lease.stop() == RELEASED

    interval = leader.RENEW_INTERVAL_SECONDS
    assert [b - began[0] for b in began] == [0, interval, 2 * interval]
    assert slept == [interval - 3] * 3


async def test_stop_admitting_ends_leadership_and_every_later_attempt(factory, clock):
    lease = lease_of(factory, clock=clock)
    await lease.attempt()
    before = await stored(factory)

    lease.stop_admitting()

    assert not lease.is_leader()
    assert await lease.attempt() == UNKNOWN
    assert await stored(factory) == before


async def test_an_attempt_after_release_does_not_take_the_lease_again(factory, clock):
    lease = lease_of(factory, clock=clock)
    await lease.attempt()

    assert await lease.stop() == RELEASED
    assert await lease.attempt() == UNKNOWN

    assert await stored(factory) is None
    assert not lease.is_leader()


async def test_release_deletes_only_this_holders_row(factory, clock, caplog):
    caplog.set_level(logging.INFO, logger=leader.__name__)
    await take(factory, "b")
    lease = lease_of(factory, holder="a", clock=clock)

    assert await lease.stop() == NOT_RELEASED

    assert (await stored(factory))[0] == "b"
    assert "Worker lease released by" not in caplog.text
    assert "not released by a" in caplog.text


async def test_a_release_is_only_claimed_once_confirmed(factory, clock, caplog):
    caplog.set_level(logging.INFO, logger=leader.__name__)
    lease = lease_of(factory, holder="a", clock=clock)
    await lease.attempt()

    def no_commit():
        db = factory()
        db.commit = AsyncMock(side_effect=RuntimeError("connection reset"))
        return db

    lease._session_factory = no_commit

    assert await lease._release() == RELEASE_FAILED

    assert "Worker lease released by" not in caplog.text
    assert "not confirmed" in caplog.text
    assert not lease.is_leader()
    assert (await stored(factory))[0] == "a"


async def test_a_release_that_hangs_is_abandoned(factory, monkeypatch):
    monkeypatch.setattr(leader, "RELEASE_CALL_SECONDS", 0.05)

    async def hang(*args):
        await asyncio.sleep(30)

    monkeypatch.setattr(leader, "release_lease", hang)
    lease = lease_of(factory)

    assert await asyncio.wait_for(lease._release(), 2) == RELEASE_FAILED


# --- Holder IDs ---


def test_holder_ids_are_unique_per_process_on_one_host():
    ids = {make_holder_id("host-1") for _ in range(1000)}

    assert len(ids) == 1000
    assert all(i.startswith("host-1-") for i in ids)
    assert LeaderLease().holder != LeaderLease().holder


def test_the_holder_id_starts_with_the_fly_machine_id(monkeypatch):
    monkeypatch.setenv("FLY_MACHINE_ID", "9185e3f4c27d83")

    assert make_holder_id().startswith("9185e3f4c27d83-")


def test_off_fly_the_holder_id_starts_with_the_hostname(monkeypatch):
    monkeypatch.delenv("FLY_MACHINE_ID", raising=False)
    monkeypatch.setattr(socket, "gethostname", lambda: "laptop")

    assert make_holder_id().startswith("laptop-")


def test_a_hostname_that_cannot_be_read_still_gives_an_id(monkeypatch):
    monkeypatch.delenv("FLY_MACHINE_ID", raising=False)

    def broken():
        raise OSError("no hostname")

    monkeypatch.setattr(socket, "gethostname", broken)

    assert make_holder_id().startswith("unknown-")


def test_a_long_host_name_still_fits_the_column_and_keeps_the_suffix():
    ids = {make_holder_id("h" * 300) for _ in range(20)}

    assert len(ids) == 20
    assert all(len(i) <= WorkerLease.holder.type.length == 100 for i in ids)


def test_a_holder_too_long_for_the_column_is_refused():
    LeaderLease(holder="h" * 100)
    with pytest.raises(ValueError):
        LeaderLease(holder="h" * 101)


# --- The statements, on SQLite ---


async def seconds_left(factory) -> float:
    async with factory() as db:
        now = await ops.db_utc_now(db)
        return ((await ops.read_lease(db, leader.LEASE_NAME))[1] - now).total_seconds()


async def test_a_free_lease_is_taken_for_the_time_asked(factory):
    assert await stored(factory) is None

    assert await take(factory, "a", 30)

    assert (await stored(factory))[0] == "a"
    assert 28 < await seconds_left(factory) <= 30


async def test_an_unexpired_lease_of_another_holder_is_left_alone(factory):
    await take(factory, "a")
    before = await stored(factory)

    assert not await take(factory, "b", 3600)

    assert await stored(factory) == before


async def test_the_holder_renews_its_own_lease(factory):
    await take(factory, "a", 30)
    first = (await stored(factory))[1]

    assert await take(factory, "a", 3600)

    assert (await stored(factory))[1] - first > timedelta(seconds=3500)


@pytest.mark.parametrize("holder", ["a", "b"], ids=["own", "other"])
async def test_an_expired_lease_is_taken_by_anyone(factory, holder):
    await take(factory, "a")
    await expire(factory)

    assert await take(factory, holder)

    assert (await stored(factory))[0] == holder
    assert await seconds_left(factory) > 28


async def test_release_removes_the_row_only_for_its_holder(factory):
    await take(factory, "a")
    async with factory() as db:
        assert not await ops.release_lease(db, leader.LEASE_NAME, "b")
        assert not await ops.release_lease(db, "another", "a")
        await db.commit()
    assert (await stored(factory))[0] == "a"

    async with factory() as db:
        assert await ops.release_lease(db, leader.LEASE_NAME, "a")
        await db.commit()

    assert await stored(factory) is None


# --- The application's start and shutdown ---


async def test_the_lifespan_starts_the_lease_first_and_releases_after_the_workers(
    monkeypatch,
):
    order: list[str] = []
    checks: dict[str, object] = {}

    class Lease:
        holder = "h"

        async def start(self):
            order.append("lease started")

        def is_leader(self):
            return False

        def begin_cycle(self):
            return None

        def stop_admitting(self):
            order.append("stop admitting")

        async def stop(self):
            order.append("lease released")

    def worker(name):
        async def loop(*args, leadership, **kwargs):
            checks[name] = leadership
            order.append("worker started")
            try:
                await asyncio.Event().wait()
            finally:
                order.append("worker cancelled")
                # A worker that takes a moment to unwind.
                await asyncio.sleep(0.01)
                order.append("worker finished")

        return loop

    lease = Lease()
    names = (
        "ttl_enforcer_loop", "replenisher_loop",
        "destroy_processor_loop", "dead_watcher_loop",
    )
    for name in names:
        monkeypatch.setattr(main, name, worker(name))
    monkeypatch.setattr(main, "LeaderLease", lambda: lease)
    monkeypatch.setattr(main, "engine", SimpleNamespace(dispose=AsyncMock()))
    monkeypatch.setattr(main.sessions, "set_pool_manager", lambda pm: None)
    monkeypatch.setattr(main.ui, "set_services", lambda *a: None)

    async with main.lifespan(SimpleNamespace(state=SimpleNamespace())):
        await asyncio.sleep(0.01)

    assert order == (
        ["lease started"]
        + ["worker started"] * 4
        + ["stop admitting"]
        + ["worker cancelled"] * 4
        + ["worker finished"] * 4
        + ["lease released"]
    )
    assert sorted(checks) == sorted(names)
    assert all(check is lease for check in checks.values())
