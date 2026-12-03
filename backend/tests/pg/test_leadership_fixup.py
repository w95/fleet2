"""Ticket 06, fixup 1, against real Postgres.

The independent review's reproductions: a cycle that outlives a lapse and
resumes after another process has done its work; renewals that commit but
whose confirmation is lost; and a lease session whose clean-up stalls. Fly is
always a mock.
"""

import asyncio
import contextlib
import logging
from itertools import count
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.db import operations as ops
from app.db.models import Machine, PoolConfig, WorkerLease
from app.workers import leader, replenisher
from app.workers.leader import (
    BACKING_OFF,
    HELD,
    NOT_HELD,
    RELEASED,
    UNKNOWN,
    LeaderLease,
)
from tests.leader_support import FakeClock, after_nth, run_cycles
from tests.pg.helpers import DEFAULT_TIMEOUT, Gate, backend_pid, gated
from tests.worker_support import flow_service


async def stored(pg_sessions):
    async with pg_sessions() as db:
        return await ops.read_lease(db, leader.LEASE_NAME)


async def set_expiry(pg_sessions, seconds: int) -> None:
    async with pg_sessions() as db:
        await db.execute(
            update(WorkerLease).values(expires_at=ops.utc_now_plus(ops.literal(seconds)))
        )
        await db.commit()


async def until(condition, timeout: float) -> None:
    async def poll():
        while not condition():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(poll(), timeout)


# ---------------------------------------------------------------------------
# 1. A cycle does not survive a lapse
# ---------------------------------------------------------------------------


def creating_service(prefix: str):
    svc = flow_service()
    ids = count(1)

    async def create(**kwargs):
        return {"id": f"m_{prefix}{next(ids)}", "private_ip": "fdaa::9"}

    svc.create_machine = AsyncMock(side_effect=create)
    return svc


async def machine_count(pg_sessions) -> int:
    async with pg_sessions() as db:
        return await db.scalar(select(func.count()).select_from(Machine))


@pytest.mark.parametrize("paused_after", ["count", "first-creation"])
async def test_a_cycle_that_lost_and_regained_leadership_creates_nothing_more(
    pg_sessions, monkeypatch, paused_after
):
    """The reviewer's schedule: A counts a short pool and loses leadership; B
    fills the pool; A leads again; A's old cycle resumes."""
    async with pg_sessions() as db:
        await db.execute(update(PoolConfig).values(desired_pool_size=3, warm_pool_min=0))
        await db.commit()
    monkeypatch.setattr(replenisher, "RATE_LIMIT_SECONDS", 0)
    clock = FakeClock()
    a = LeaderLease(pg_sessions, holder="a", clock=clock)
    b = LeaderLease(pg_sessions, holder="b", clock=FakeClock())
    assert await a.attempt() == HELD
    svc_a, svc_b = creating_service("a"), creating_service("b")

    gate = Gate()
    name = "count_machines_by_pool" if paused_after == "count" else "create_machine"
    real = getattr(replenisher, name)
    calls = []

    async def held_once(*args, **kwargs):
        result = await real(*args, **kwargs)
        calls.append(1)
        if len(calls) == 1:
            await gate.wait()
        return result

    monkeypatch.setattr(replenisher, name, held_once)

    cycle = asyncio.create_task(
        run_cycles(
            monkeypatch,
            replenisher,
            replenisher.replenisher_loop(svc_a, pg_sessions, leadership=a),
        )
    )
    try:
        await gate.reached()
        made_by_a = svc_a.create_machine.await_count

        clock.stall()
        await set_expiry(pg_sessions, -1)
        assert await b.attempt() == HELD
        await replenisher.run_once(svc_b, pg_sessions, is_leader=b.begin_cycle())
        assert await machine_count(pg_sessions) == 3
        assert await b.stop() == RELEASED
        assert await a.attempt() == HELD
        assert a.is_leader() and a.epoch == 2

        gate.open()
        await asyncio.wait_for(cycle, DEFAULT_TIMEOUT)
    finally:
        cycle.cancel()

    assert made_by_a == (0 if paused_after == "count" else 1)
    assert svc_a.create_machine.await_count == made_by_a
    assert svc_b.create_machine.await_count == 3 - made_by_a
    assert await machine_count(pg_sessions) == 3


# ---------------------------------------------------------------------------
# 2. Commits that land unconfirmed do not starve the other process
# ---------------------------------------------------------------------------


class LostConfirmations:
    """A session factory whose commits, while ``losing``, reach the database
    and then raise: the write landed and the process cannot know."""

    def __init__(self, pg_sessions) -> None:
        self.pg_sessions = pg_sessions
        self.losing = False
        self.landed = 0

    def __call__(self):
        db = self.pg_sessions()
        real = db.commit

        async def commit():
            await real()
            if self.losing:
                self.landed += 1
                raise ConnectionError("connection reset after COMMIT")

        db.commit = commit
        return db


async def test_a_process_whose_confirmations_are_lost_lets_the_other_take_over(
    pg_sessions, monkeypatch, caplog
):
    lease_s, margin, interval, call = 1, 0.3, 0.2, 1.0
    hold_off = lease_s + call + interval
    monkeypatch.setattr(leader, "LEASE_SECONDS", lease_s)
    monkeypatch.setattr(leader, "SAFETY_MARGIN_SECONDS", margin)
    monkeypatch.setattr(leader, "RENEW_INTERVAL_SECONDS", interval)
    monkeypatch.setattr(leader, "LEASE_CALL_SECONDS", call)
    monkeypatch.setattr(leader, "HOLD_OFF_SECONDS", hold_off)
    sessions = LostConfirmations(pg_sessions)
    a = LeaderLease(sessions, holder="a")
    b = LeaderLease(pg_sessions, holder="b")
    loop = asyncio.get_running_loop()
    await a.start()
    await b.start()
    try:
        assert a.is_leader() and not b.is_leader()
        sessions.losing = True
        await until(lambda: not a.is_leader(), timeout=2)
        lapsed_at = loop.time()
        # Renewals landed while a still led, extending the row.
        assert sessions.landed >= 1

        await until(b.is_leader, timeout=lease_s + interval + 1.5)

        # About one lease length plus one interval, with room.
        assert loop.time() - lapsed_at < lease_s + interval + 0.6
        assert (await stored(pg_sessions))[0] == "b"
        landed = sessions.landed

        # a, past its hold-off, asks again and is simply refused.
        await asyncio.sleep(hold_off)
        assert b.is_leader() and not a.is_leader()
        assert sessions.landed == landed
        assert await a.attempt() == NOT_HELD
    finally:
        sessions.losing = False
        await a.stop()
        await b.stop()


async def test_while_backing_off_nothing_is_written_to_the_row(pg_sessions):
    clock = FakeClock()
    sessions = LostConfirmations(pg_sessions)
    a = LeaderLease(sessions, holder="a", clock=clock)
    sessions.losing = True
    assert await a.attempt() == UNKNOWN
    before = await stored(pg_sessions)
    assert before[0] == "a"  # it landed

    assert await a.attempt() == BACKING_OFF

    assert await stored(pg_sessions) == before


@pytest.mark.parametrize("refusal", ["lock-timeout", "statement-timeout", "error"])
async def test_a_statement_postgres_refused_needs_no_back_off(
    pg_sessions, monkeypatch, refusal
):
    monkeypatch.setattr(leader, "LEASE_DB_TIMEOUT", "200ms")
    a = LeaderLease(pg_sessions, holder="a", clock=FakeClock())

    async with pg_sessions() as other:
        if refusal == "lock-timeout":
            await other.execute(text("LOCK TABLE worker_leases IN ACCESS EXCLUSIVE MODE"))
            assert await a.attempt() == UNKNOWN
        else:
            sql = "SELECT pg_sleep(5)" if refusal == "statement-timeout" else "SELECT 1 / 0"

            async def refused(db, *args):
                await db.execute(text(sql))

            with monkeypatch.context() as patch:
                patch.setattr(leader, "acquire_lease", refused)
                assert await a.attempt() == UNKNOWN
        await other.rollback()

    assert await a.attempt() == HELD


async def test_a_connection_lost_during_the_statement_is_backed_off(
    pg_sessions, monkeypatch
):
    a = LeaderLease(pg_sessions, holder="a", clock=FakeClock())

    async def terminated(db, *args):
        await db.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))

    with monkeypatch.context() as patch:
        patch.setattr(leader, "acquire_lease", terminated)
        assert await a.attempt() == UNKNOWN

    assert await a.attempt() == BACKING_OFF


# ---------------------------------------------------------------------------
# 3. A stalled clean-up, over a network that stops answering
# ---------------------------------------------------------------------------


class Proxy:
    """A TCP relay to the test database that can stop passing on anything the
    server says, the end of the stream included: what a client sees when the
    network, or the server, stalls. Closing the client side closes the server
    side."""

    def __init__(self, host: str, port: int) -> None:
        self.host, self.port = host, port
        self.flowing = asyncio.Event()
        self.flowing.set()
        self.tasks: set[asyncio.Task] = set()
        self.writers: list = []

    async def start(self) -> int:
        self.server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[1]

    async def _serve(self, client_reader, client_writer) -> None:
        server_reader, server_writer = await asyncio.open_connection(self.host, self.port)
        self.writers += [client_writer, server_writer]

        async def up():
            with contextlib.suppress(OSError):
                while data := await client_reader.read(65536):
                    server_writer.write(data)
                    await server_writer.drain()
            server_writer.close()

        async def down():
            with contextlib.suppress(OSError):
                while data := await server_reader.read(65536):
                    await self.flowing.wait()
                    client_writer.write(data)
                    await client_writer.drain()
            await self.flowing.wait()
            client_writer.close()

        for pump in (up(), down()):
            task = asyncio.create_task(pump)
            self.tasks.add(task)

    def freeze(self) -> None:
        self.flowing.clear()

    async def close(self) -> None:
        self.flowing.set()
        self.server.close()
        for writer in self.writers:
            writer.close()
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)


@pytest_asyncio.fixture
async def proxied(pg_url, pg_engine):
    """(proxy, engine through it, its session factory)."""
    assert pg_url.database.endswith("_test")
    proxy = Proxy(pg_url.host, pg_url.port)
    port = await proxy.start()
    engine = create_async_engine(pg_url.set(host="127.0.0.1", port=port), pool_size=2)
    try:
        yield proxy, engine, async_sessionmaker(
            engine, class_=AsyncSession, expire_on_commit=False
        )
    finally:
        await proxy.close()
        await asyncio.wait_for(engine.dispose(), 10)


BUDGET = 1.5


@pytest.mark.parametrize("stalled_at", ["rollback", "commit", "connect"])
async def test_an_attempt_on_a_connection_that_stops_answering_returns_in_budget(
    pg_sessions, proxied, monkeypatch, stalled_at
):
    proxy, engine, sessions = proxied
    monkeypatch.setattr(leader, "LEASE_CALL_SECONDS", BUDGET)
    if stalled_at == "rollback":
        assert await LeaderLease(pg_sessions, holder="b").attempt() == HELD
    a = LeaderLease(sessions, holder="a", clock=FakeClock())
    if stalled_at == "connect":
        proxy.freeze()
    else:
        real = ops.acquire_lease

        async def then_freeze(*args):
            held = await real(*args)
            proxy.freeze()
            return held

        monkeypatch.setattr(leader, "acquire_lease", then_freeze)
    loop = asyncio.get_running_loop()
    started = loop.time()

    attempt = asyncio.create_task(a.attempt())
    done, _ = await asyncio.wait({attempt}, timeout=BUDGET + 3)

    assert done, "the attempt is still waiting on the stalled connection"
    assert loop.time() - started < BUDGET + 0.5
    assert attempt.result() == (NOT_HELD if stalled_at == "rollback" else UNKNOWN)
    assert not a.is_leader()
    # The connection was given up, not left checked out behind a stuck close.
    await until(lambda: not a._closing and engine.pool.checkedout() == 0, timeout=2)


async def test_a_cancelled_attempt_on_a_silent_connection_ends_at_once(
    proxied, monkeypatch
):
    """A shutdown cancels the renewal task: that must not wait on the
    connection either."""
    proxy, engine, sessions = proxied
    a = LeaderLease(sessions, holder="a")
    assert await a.attempt() == HELD
    real = ops.acquire_lease
    sent = asyncio.Event()

    async def then_freeze(*args):
        held = await real(*args)
        proxy.freeze()
        sent.set()
        return held

    monkeypatch.setattr(leader, "acquire_lease", then_freeze)
    attempt = asyncio.create_task(a.attempt())
    await asyncio.wait_for(sent.wait(), 2)
    await asyncio.sleep(0.1)  # the commit is now waiting for its answer
    loop = asyncio.get_running_loop()
    started = loop.time()

    attempt.cancel()
    done, _ = await asyncio.wait({attempt}, timeout=4)

    assert done and attempt.cancelled()
    assert loop.time() - started < 1
    await until(lambda: not a._closing and engine.pool.checkedout() == 0, timeout=2)


async def close_waiting_on_a_silent_rollback(proxy, monkeypatch):
    """Make the next attempt's statement run and then fail, so closing its
    session has a rollback to send, whose answer the relay withholds. Returns
    an event set once that close is under way."""
    closing = asyncio.Event()
    real_close = AsyncSession.close
    real = ops.acquire_lease

    async def close(session):
        if not proxy.flowing.is_set():
            closing.set()
        await real_close(session)

    async def then_fail(*args):
        await real(*args)
        proxy.freeze()
        raise RuntimeError("after the statement")

    monkeypatch.setattr(AsyncSession, "close", close)
    monkeypatch.setattr(leader, "acquire_lease", then_fail)
    return closing


async def test_a_cancellation_while_the_close_waits_on_a_silent_connection_gives_it_up(
    proxied, monkeypatch
):
    proxy, engine, sessions = proxied
    # Far past the assertions: only the cancellation can end the close here.
    monkeypatch.setattr(leader, "LEASE_CALL_SECONDS", 8.0)
    a = LeaderLease(sessions, holder="a")
    assert await a.attempt() == HELD
    assert engine.pool.checkedout() == 0
    closing = await close_waiting_on_a_silent_rollback(proxy, monkeypatch)
    attempt = asyncio.create_task(a.attempt())
    await asyncio.wait_for(closing.wait(), 2)
    await asyncio.sleep(0.1)  # the rollback is waiting for its answer
    assert not attempt.done()
    assert engine.pool.checkedout() == 1 and len(a._closing) == 1

    attempt.cancel()
    done, _ = await asyncio.wait({attempt}, timeout=1)

    assert done and attempt.cancelled()
    await until(lambda: not a._closing and engine.pool.checkedout() == 0, timeout=2)


async def test_stop_during_a_silent_close_gives_the_connection_up_within_its_bound(
    proxied, monkeypatch
):
    """The reviewer's reproduction: stop() cancels the renewer while its
    session's rollback is unanswered."""
    proxy, engine, sessions = proxied
    monkeypatch.setattr(leader, "RENEW_INTERVAL_SECONDS", 0.1)
    monkeypatch.setattr(leader, "LEASE_CALL_SECONDS", 8.0)
    monkeypatch.setattr(leader, "RELEASE_CALL_SECONDS", BUDGET)
    a = LeaderLease(sessions, holder="a")
    await a.start()
    assert a.is_leader()
    closing = await close_waiting_on_a_silent_rollback(proxy, monkeypatch)
    await asyncio.wait_for(closing.wait(), 2)
    await asyncio.sleep(0.1)
    assert len(a._closing) == 1
    loop = asyncio.get_running_loop()
    started = loop.time()

    stop = asyncio.create_task(a.stop())
    done, _ = await asyncio.wait({stop}, timeout=BUDGET + 4)

    assert done, "shutdown is still waiting"
    assert loop.time() - started < BUDGET + leader.SHUTDOWN_CLOSE_WAIT_SECONDS + 0.5
    await until(lambda: not a._closing and engine.pool.checkedout() == 0, timeout=2)


async def test_shutdown_returns_when_the_connection_stops_answering(
    proxied, monkeypatch
):
    proxy, engine, sessions = proxied
    monkeypatch.setattr(leader, "RELEASE_CALL_SECONDS", BUDGET)
    a = LeaderLease(sessions, holder="a")
    await a.start()
    assert a.is_leader()
    proxy.freeze()
    loop = asyncio.get_running_loop()
    started = loop.time()

    stop = asyncio.create_task(a.stop())
    done, _ = await asyncio.wait({stop}, timeout=BUDGET + 4)

    assert done, "shutdown is still waiting"
    assert loop.time() - started < BUDGET + leader.SHUTDOWN_CLOSE_WAIT_SECONDS + 0.5
    assert not a.is_leader()


async def test_a_slow_close_after_the_connection_was_returned_terminates_nothing(
    pg_sessions, monkeypatch, caplog
):
    """The connection is back in the pool: terminating it would break its next
    user."""
    monkeypatch.setattr(leader, "LEASE_CALL_SECONDS", 1.0)
    release = asyncio.Event()
    pids = []

    def sessions():
        db = pg_sessions()
        real = db.close

        async def close():
            await real()
            await release.wait()

        db.close = close
        return db

    async def pid():
        async with pg_sessions() as db:
            return await backend_pid(db)

    real = ops.acquire_lease

    async def noted(db, *args):
        pids.append(await backend_pid(db))
        return await real(db, *args)

    monkeypatch.setattr(leader, "acquire_lease", noted)
    a = LeaderLease(sessions, holder="a")

    try:
        assert await asyncio.wait_for(a.attempt(), 3) == HELD
        assert "could not be terminated" in caplog.text
        assert await pid() == pids[0]
    finally:
        release.set()


async def test_the_server_ends_a_lease_transaction_left_idle(pg_sessions, monkeypatch):
    """A client that stops between the statement and the commit does not keep
    the row locked: the server rolls it back and another process takes it."""
    monkeypatch.setattr(leader, "LEASE_IDLE_TIMEOUT", "300ms")
    monkeypatch.setattr(leader, "LEASE_CALL_SECONDS", 8.0)
    a = LeaderLease(pg_sessions, holder="a")
    b = LeaderLease(pg_sessions, holder="b")
    gate = Gate()
    real = ops.acquire_lease

    async def paused_for_a(db, name, holder, seconds):
        held = await real(db, name, holder, seconds)
        if holder == "a":
            await gate.wait()
        return held

    monkeypatch.setattr(leader, "acquire_lease", paused_for_a)
    stuck = asyncio.create_task(a.attempt())
    await gate.reached()
    try:
        # b waits for a's uncommitted row until the server ends a's session.
        assert await asyncio.wait_for(b.attempt(), DEFAULT_TIMEOUT) == HELD
        assert not stuck.done()
    finally:
        gate.open()
    assert await asyncio.wait_for(stuck, DEFAULT_TIMEOUT) == UNKNOWN
    assert not a.is_leader()
    assert (await stored(pg_sessions))[0] == "b"


# ---------------------------------------------------------------------------
# 4. An attempt in progress cannot write the row after the release
# ---------------------------------------------------------------------------


async def test_an_attempt_paused_before_its_statement_cannot_retake_a_released_lease(
    pg_sessions, monkeypatch
):
    a = LeaderLease(pg_sessions, holder="a")
    assert await a.attempt() == HELD
    gate = Gate()
    monkeypatch.setattr(leader, "acquire_lease", gated(ops.acquire_lease, before=gate))
    attempt = asyncio.create_task(a.attempt())
    await gate.reached()

    stop = asyncio.create_task(a.stop())
    done, _ = await asyncio.wait({stop}, timeout=0.3)
    assert not done, "the release did not wait for the attempt in progress"
    gate.open()
    await asyncio.wait_for(attempt, DEFAULT_TIMEOUT)

    assert await asyncio.wait_for(stop, DEFAULT_TIMEOUT) == RELEASED
    assert await stored(pg_sessions) is None
    assert not a.is_leader()
