"""Session creation's bounds against real Postgres (F1): the database's
timeouts on every creation transaction, a database that stops answering for
longer than the deadline, and a client that disconnects before or during the
commit that makes its session live.

A stall is made with a relay between the code and the server that holds
what either side sends (``Relay``), the way a paused server or a network
partition does: what was sent during the stall is delivered once it ends.
"""

import asyncio
import contextlib

import pytest
import pytest_asyncio
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.db import operations as ops
from app.db import states
from app.db.engine import dispose_within
from app.db.models import Machine, Session
from app.services import machine_flows, pool_manager
from app.services.pool_manager import (
    CLIENT_GONE,
    CREATE_DEADLINE,
    ClientGone,
    CreateTimedOut,
    PoolManager,
)
from app.services.proxy_service import ProxyService
from tests.pg.helpers import make_machine
from tests.worker_support import flow_service


class Relay:
    """A TCP relay to the test database that can hold what the client sends
    (``up``), what the server sends (``down``), or both, until ``thaw``.
    Nothing is lost: held bytes are passed on, in order, once it thaws. The
    end of a stream is held the same way."""

    def __init__(self, host: str, port: int) -> None:
        self.host, self.port = host, port
        self.up = asyncio.Event()
        self.down = asyncio.Event()
        self.up.set()
        self.down.set()
        self.tasks: set[asyncio.Task] = set()
        self.writers: list = []
        # One flag per connection: set by ``cut`` for those open then.
        self.connections: list[dict] = []

    async def start(self) -> int:
        self.server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[1]

    async def _serve(self, client_reader, client_writer) -> None:
        server_reader, server_writer = await asyncio.open_connection(self.host, self.port)
        self.writers += [client_writer, server_writer]
        connection = {"cut": False}
        self.connections.append(connection)

        async def pump(reader, writer, flowing: asyncio.Event) -> None:
            with contextlib.suppress(OSError):
                while data := await reader.read(65536):
                    await flowing.wait()
                    if connection["cut"]:
                        break  # held bytes are dropped, never delivered
                    writer.write(data)
                    await writer.drain()
            await flowing.wait()
            writer.close()

        for task in (
            asyncio.create_task(pump(client_reader, server_writer, self.up)),
            asyncio.create_task(pump(server_reader, client_writer, self.down)),
        ):
            self.tasks.add(task)

    def freeze(self, *, up: bool = True, down: bool = True) -> None:
        if up:
            self.up.clear()
        if down:
            self.down.clear()

    def thaw(self) -> None:
        self.up.set()
        self.down.set()

    def cut(self) -> None:
        """End the stall by cutting every connection open now: what they
        held is dropped, and each side sees its peer close. Later
        connections pass as usual."""
        for connection in self.connections:
            connection["cut"] = True
        self.thaw()

    async def close(self) -> None:
        self.thaw()
        self.server.close()
        for writer in self.writers:
            writer.close()
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)


@pytest_asyncio.fixture
async def relay(pg_url, pg_engine):
    """(relay, a session factory whose connections go through it)."""
    assert pg_url.database.endswith("_test")
    relay = Relay(pg_url.host, pg_url.port)
    port = await relay.start()
    engine = create_async_engine(pg_url.set(host="127.0.0.1", port=port), pool_size=5)
    try:
        yield relay, async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    finally:
        relay.thaw()
        await drain()
        await dispose_within(engine)
        await relay.close()


async def drain(timeout: float = 30.0) -> None:
    """Wait for every background task a creation started."""
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while pool_manager.background_tasks():
        assert loop.time() < end, "background tasks still running"
        await asyncio.wait(pool_manager.background_tasks(), timeout=max(0.0, end - loop.time()))


def manager(sessions, svc=None) -> PoolManager:
    svc = svc or flow_service("stopped")
    return PoolManager(svc, None, ProxyService(svc), session_factory=sessions)


async def sessions_in(pg_sessions) -> list:
    async with pg_sessions() as db:
        return list((await db.execute(select(Session))).scalars().all())


async def machine_row(pg_sessions, machine_id: str):
    async with pg_sessions() as db:
        return (
            await db.execute(
                select(Machine.pool, Machine.generation, Machine.session_id).where(
                    Machine.id == machine_id
                )
            )
        ).one()


async def eventually(check, timeout: float = 10.0):
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while True:
        found = await check()
        if found or loop.time() > end:
            return found
        await asyncio.sleep(0.05)


async def show_timeouts(db) -> tuple:
    return tuple(
        [
            (await db.execute(text(f"SHOW {name}"))).scalar()
            for name in (
                "statement_timeout",
                "idle_in_transaction_session_timeout",
                "lock_timeout",
            )
        ]
    )


# --- Every creation transaction is bounded in the database ---


async def test_the_hot_path_transaction_carries_the_timeouts(pg_sessions, pg_seed, monkeypatch):
    await pg_seed(make_machine("m1", pool="hot"))
    seen = []
    real = ops.claim_hot_machine

    async def spy(db, **kwargs):
        seen.append(await show_timeouts(db))
        return await real(db, **kwargs)

    monkeypatch.setattr(ops, "claim_hot_machine", spy)
    view = await manager(pg_sessions).create_session(ttl=600)

    assert view["machine_id"] == "m1"
    assert seen == [("10s", "10s", "5s")]
    # Only creation's transactions: a session from the plain factory has
    # the server's defaults.
    async with pg_sessions() as db:
        assert (await show_timeouts(db))[:2] == ("0", "0")


async def test_the_cold_start_outcome_transaction_carries_the_timeouts(
    pg_sessions, pg_seed, monkeypatch
):
    await pg_seed(make_machine("m1", pool="cold"))
    seen = []
    real = machine_flows.transition_machine

    async def spy(db, *args, **kwargs):
        seen.append(await show_timeouts(db))
        return await real(db, *args, **kwargs)

    monkeypatch.setattr(machine_flows, "transition_machine", spy)
    view = await manager(pg_sessions).create_session(ttl=600)

    assert view["machine_id"] == "m1"
    assert seen == [("10s", "10s", "5s")]  # starting → assigned, with the session


async def test_the_session_insert_and_the_return_of_a_machine_carry_the_timeouts(
    pg_sessions, pg_seed, monkeypatch
):
    """The transaction that inserts the session, and the one that returns a
    started cold machine for a client that left, are creation transactions
    too."""
    await pg_seed(make_machine("m1", pool="cold"))
    seen = {}
    real_insert, real_move = ops.insert_live_session, ops.transition_machine

    async def insert_spy(db, *args, **kwargs):
        seen["insert"] = await show_timeouts(db)
        return await real_insert(db, *args, **kwargs)

    async def move_spy(db, *args, **kwargs):
        if kwargs.get("reason") == CLIENT_GONE:
            seen["return"] = await show_timeouts(db)
        return await real_move(db, *args, **kwargs)

    monkeypatch.setattr(ops, "insert_live_session", insert_spy)
    monkeypatch.setattr(ops, "transition_machine", move_spy)

    async def gone() -> bool:
        return True

    with pytest.raises(ClientGone):
        await manager(pg_sessions).create_session(ttl=600, is_disconnected=gone)
    await drain()

    assert seen == {"insert": ("10s", "10s", "5s"), "return": ("10s", "10s", "5s")}
    pool, _, link = await machine_row(pg_sessions, "m1")
    assert (pool, link) == (states.COLD, None)


# --- A database that stops answering ---


async def test_a_stall_longer_than_the_deadline_answers_in_time_and_creates_nothing(
    relay, pg_sessions, pg_seed, monkeypatch
):
    relay, sessions = relay
    await pg_seed(make_machine("m1", pool="hot"))
    monkeypatch.setattr(pool_manager, "CREATE_DEADLINE_SECONDS", 1.5)
    relay.freeze()
    loop = asyncio.get_running_loop()
    began = loop.time()

    with pytest.raises(CreateTimedOut, match="no session was created"):
        await manager(sessions).create_session(ttl=600)

    assert 1.5 <= loop.time() - began < 2.5
    relay.thaw()
    await drain()
    assert await sessions_in(pg_sessions) == []
    assert tuple(await machine_row(pg_sessions, "m1")) == (states.HOT, 0, None)


async def test_a_stall_inside_the_session_transaction_rolls_it_back(
    relay, pg_sessions, pg_seed, monkeypatch
):
    """The server has assigned the claimed machine and inserted the session
    in the creation's transaction when it stops answering: once it answers
    again, that transaction is rolled back. The machine stays as its
    committed claim left it, ``starting``, for the dead watcher, as after
    any interrupted flow."""
    relay, sessions = relay
    await pg_seed(make_machine("m1", pool="hot"))
    monkeypatch.setattr(pool_manager, "CREATE_DEADLINE_SECONDS", 1.5)
    real = ops.insert_live_session

    async def then_stall(db, *args, **kwargs):
        inserted = await real(db, *args, **kwargs)
        relay.freeze()
        return inserted

    monkeypatch.setattr(ops, "insert_live_session", then_stall)

    with pytest.raises(CreateTimedOut, match="no session was created"):
        await manager(sessions).create_session(ttl=600)

    relay.thaw()
    await drain()

    async def rolled_back():
        return tuple(await machine_row(pg_sessions, "m1")) == (states.STARTING, 1, None)

    assert await eventually(rolled_back)
    assert await sessions_in(pg_sessions) == []


# --- The client disconnects ---


async def test_a_client_gone_before_the_commit_leaves_nothing(pg_sessions, pg_seed):
    await pg_seed(make_machine("m1", pool="hot"))

    async def gone() -> bool:
        return True

    with pytest.raises(ClientGone, match="nothing was created"):
        await manager(pg_sessions).create_session(ttl=600, is_disconnected=gone)
    await drain()

    assert await sessions_in(pg_sessions) == []
    # Claimed (hot → starting) for its check, then returned (starting → hot).
    assert tuple(await machine_row(pg_sessions, "m1")) == (states.HOT, 2, None)


async def test_a_client_gone_during_the_commit_gets_its_session_released(
    relay, pg_sessions, pg_seed
):
    """The server commits, then its answer is held while the client leaves:
    once the commit returns, the session is ended through the release flow
    and its machine stopped back to cold."""
    relay, sessions = relay
    await pg_seed(make_machine("m1", pool="hot"))
    loop = asyncio.get_running_loop()
    asked = []

    async def is_disconnected() -> bool:
        asked.append(loop.time())
        if len(asked) == 1:
            # Immediately before the commit: hold the server's answer to it.
            relay.freeze(up=False)
            loop.call_later(0.5, relay.thaw)
            return False
        return True

    with pytest.raises(ClientGone, match="is being ended"):
        await manager(sessions).create_session(ttl=600, is_disconnected=is_disconnected)
    await drain()

    [session] = await sessions_in(pg_sessions)
    assert (session.status, session.release_reason) == ("released", CLIENT_GONE)
    pool, _, link = await machine_row(pg_sessions, "m1")
    assert (pool, link) == (states.COLD, None)


async def test_past_the_deadline_during_the_commit_a_landed_commit_is_ended(
    relay, pg_sessions, pg_seed, monkeypatch
):
    """The commit reaches the server, its answer does not reach the client,
    and the deadline passes: the outcome is unknown, so the session is
    ended in the background once the database answers."""
    relay, sessions = relay
    await pg_seed(make_machine("m1", pool="hot"))
    monkeypatch.setattr(pool_manager, "CREATE_DEADLINE_SECONDS", 1.0)

    async def is_disconnected() -> bool:
        relay.freeze(up=False)
        return False

    with pytest.raises(CreateTimedOut, match="ended as soon as the database answers") as e:
        await manager(sessions).create_session(ttl=600, is_disconnected=is_disconnected)
    assert e.value.stage == "committing"

    relay.thaw()
    await drain()
    [session] = await sessions_in(pg_sessions)
    assert (session.status, session.release_reason) == ("released", CREATE_DEADLINE)
    pool, _, link = await machine_row(pg_sessions, "m1")
    assert (pool, link) == (states.COLD, None)


async def test_past_the_deadline_a_commit_delivered_after_the_stall_is_ended(
    relay, pg_sessions, pg_seed, monkeypatch
):
    """Both directions held from just before the commit: the commit reaches
    the server only once the stall ends, after the request gave up, and
    lands then. The clean-up waits for it and ends the session."""
    relay, sessions = relay
    await pg_seed(make_machine("m1", pool="hot"))
    monkeypatch.setattr(pool_manager, "CREATE_DEADLINE_SECONDS", 1.0)

    async def is_disconnected() -> bool:
        relay.freeze()
        return False

    with pytest.raises(CreateTimedOut) as e:
        await manager(sessions).create_session(ttl=600, is_disconnected=is_disconnected)
    assert e.value.stage == "committing"

    await asyncio.sleep(0.5)
    relay.thaw()
    await drain()

    [session] = await sessions_in(pg_sessions)
    assert (session.status, session.release_reason) == ("released", CREATE_DEADLINE)
    pool, _, link = await machine_row(pg_sessions, "m1")
    assert (pool, link) == (states.COLD, None)


async def test_past_the_deadline_a_commit_that_never_arrives_leaves_nothing(
    relay, pg_sessions, pg_seed, monkeypatch
):
    """Both directions held from just before the commit, then the connection
    cut: the server never receives the commit and rolls the transaction
    back. The clean-up waits for that, finds no session, and ends nothing;
    the claim is rolled back with it."""
    relay, sessions = relay
    await pg_seed(make_machine("m1", pool="hot"))
    monkeypatch.setattr(pool_manager, "CREATE_DEADLINE_SECONDS", 1.0)

    async def is_disconnected() -> bool:
        relay.freeze()
        return False

    with pytest.raises(CreateTimedOut) as e:
        await manager(sessions).create_session(ttl=600, is_disconnected=is_disconnected)
    assert e.value.stage == "committing"

    relay.cut()
    await drain()

    assert await sessions_in(pg_sessions) == []
    # The hot claim was committed on its own before the check: the machine
    # stays starting, for the dead watcher, as after any interrupted flow.
    assert tuple(await machine_row(pg_sessions, "m1")) == (states.STARTING, 1, None)


async def test_bounded_sessions_bound_every_transaction_even_one_already_begun(pg_sessions):
    """A factory that has already begun the transaction (as a test's
    recording factory does) gets it bounded at once; the session's later
    transactions are bounded as they begin."""

    @contextlib.asynccontextmanager
    async def begins_first():
        async with pg_sessions() as db:
            await db.execute(text("SELECT 1"))
            yield db

    bounded = ops.bounded_sessions(begins_first, statement_timeout="7s", idle_timeout="8s")
    async with bounded() as db:
        assert (await show_timeouts(db))[:2] == ("7s", "8s")
        await db.commit()
        assert (await show_timeouts(db))[:2] == ("7s", "8s")
