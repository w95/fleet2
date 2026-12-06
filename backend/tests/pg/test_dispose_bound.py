"""Disposing of an engine whose server never answers its goodbye (the likely
cause of a stalled test run), against real connections through a relay that
withholds everything the server says, the end of the stream included.
"""

import asyncio
import inspect
import logging

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.db import engine as db_engine
from app.db.engine import dispose_within, track_connections
from tests.pg import conftest
from tests.pg.test_leadership_fixup import Proxy

SECONDS, GRACE = 0.5, 1.0


@pytest_asyncio.fixture
async def relay(pg_url, pg_engine):
    """(proxy, the test database's URL through it)."""
    assert pg_url.database.endswith("_test")
    proxy = Proxy(pg_url.host, pg_url.port)
    port = await proxy.start()
    try:
        yield proxy, pg_url.set(host="127.0.0.1", port=port)
    finally:
        # Lets anything still waiting on the relay end.
        await proxy.close()


async def idle_and_checked_out(engine):
    """Leave one connection idle in the pool and one checked out."""
    idle = await engine.connect()
    busy = await engine.connect()
    for connection in (idle, busy):
        await connection.execute(text("SELECT 1"))
        await connection.rollback()
    await idle.close()
    return busy


async def finished(awaitable, limit: float):
    task = asyncio.ensure_future(awaitable)
    done, _ = await asyncio.wait({task}, timeout=limit)
    if not done:
        task.cancel()
    assert done, f"still running after {limit}s"
    return task


async def test_dispose_terminates_connections_that_never_see_the_server_close(
    relay, caplog
):
    proxy, url = relay
    engine = create_async_engine(url, pool_size=2)
    track_connections(engine)
    busy = await idle_and_checked_out(engine)
    proxy.freeze()
    loop = asyncio.get_running_loop()
    started = loop.time()

    task = await finished(dispose_within(engine, SECONDS, GRACE), SECONDS + GRACE + 2)

    took = loop.time() - started
    # The dispose alone was stuck: only the terminate, at the bound, ended it.
    assert task.result() is True
    assert SECONDS - 0.02 <= took < SECONDS + 0.5
    assert "terminated 2 connection(s)" in caplog.text
    assert "abandoned" not in caplog.text
    # The checked-out one was terminated under its user: give it up.
    await busy.invalidate()
    await busy.close()


async def test_the_pg_engine_fixtures_teardown_is_bounded(relay, monkeypatch, caplog):
    """The fixture itself, driven by hand on an engine behind the relay."""
    proxy, url = relay
    monkeypatch.setattr(db_engine, "DISPOSE_SECONDS", SECONDS)
    monkeypatch.setattr(db_engine, "DISPOSE_GRACE_SECONDS", GRACE)
    fixture = inspect.unwrap(conftest.pg_engine)
    generator = fixture(url)
    engine = await generator.__anext__()
    assert engine.url.port == url.port
    async with engine.connect() as connection:
        await connection.execute(text("SELECT 1"))
    proxy.freeze()
    loop = asyncio.get_running_loop()
    started = loop.time()

    task = await finished(generator.__anext__(), SECONDS + GRACE + 2)

    assert isinstance(task.exception(), StopAsyncIteration)
    assert loop.time() - started < SECONDS + 0.5
    assert "did not finish within" in caplog.text
    assert "terminated 0" not in caplog.text and "abandoned" not in caplog.text
