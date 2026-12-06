"""Fixtures for the Postgres test tier.

Every test under tests/pg/ carries the ``postgres`` marker (added in
tests/conftest.py), so it runs only with ``-m postgres``. The tier needs
TEST_DATABASE_URL and skips without it. The database name must end in
``_test``; anything else is refused before a single table is touched.

Unlike the SQLite unit tier, tests here use independent connections and
committed data:

* ``pg_engine``   engine on a clean database (schema migrated to head, tables
                  empty except the ``pool_config`` row 1 that migration 0002
                  guarantees, at its model defaults).
* ``pg_sessions`` session factory; each session checks out its own connection.
* ``pg_seed``     adds rows in a session of its own and commits them.

Helpers for building rows and forcing interleavings are in tests/pg/helpers.py.
"""

import asyncio
import os
from collections.abc import AsyncIterator, Awaitable, Callable

import pytest
import pytest_asyncio
from sqlalchemy import insert, text
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.db.engine import dispose_within, track_connections
from app.db.migrate import migrate
from app.db.models import Base, PoolConfig
from tests.pg.safety import (
    UnsafeTestDatabase,
    assert_migration_target,
    assert_test_database,
    require_test_database,
)

TEST_DATABASE_URL_ENV = "TEST_DATABASE_URL"

# Schema is rebuilt once per test run, by the migration runner from an empty
# database, then tables are truncated per test.
_schema = {"ready": False}

# Bounds how long setup waits for a lock (e.g. a connection a failed test
# left open), so the run fails instead of hanging.
_SETUP_LOCK_TIMEOUT = "5s"


@pytest.fixture(scope="session")
def pg_url() -> URL:
    """The validated TEST_DATABASE_URL, in canonical form (database in the
    path, no query). Skips the tier when it is unset. Use only this URL."""
    raw = os.environ.get(TEST_DATABASE_URL_ENV)
    if not raw:
        pytest.skip(f"{TEST_DATABASE_URL_ENV} is not set; skipping the Postgres tier")
    try:
        return require_test_database(raw)
    except UnsafeTestDatabase as exc:
        pytest.fail(str(exc), pytrace=False)


async def _reset_database(engine: AsyncEngine, url: URL) -> None:
    """Give the test a clean database. Refuses anything not named *_test."""
    if not _schema["ready"]:
        # The exact string the runner gets, checked on the exact connection
        # it will make, before anything is dropped.
        migration_url = await assert_migration_target(url.render_as_string(hide_password=False))
        async with engine.begin() as conn:
            await assert_test_database(conn)
            await conn.execute(text(f"SET LOCAL lock_timeout = '{_SETUP_LOCK_TIMEOUT}'"))
            await conn.run_sync(Base.metadata.drop_all)
            await conn.execute(text("DROP TABLE IF EXISTS alembic_version"))
        # The runner starts event loops of its own, so it runs in a thread.
        # One attempt: a lock held here means a connection was left open.
        await asyncio.to_thread(
            migrate,
            migration_url,
            lock_timeout=_SETUP_LOCK_TIMEOUT,
            attempts=1,
        )

    async with engine.begin() as conn:
        await assert_test_database(conn)
        await conn.execute(text(f"SET LOCAL lock_timeout = '{_SETUP_LOCK_TIMEOUT}'"))
        tables = ", ".join(t.name for t in Base.metadata.sorted_tables)
        await conn.execute(text(f"TRUNCATE TABLE {tables} RESTART IDENTITY CASCADE"))
        # Migration 0002 guarantees this row; the code relies on it.
        await conn.execute(insert(PoolConfig).values(id=1))
    _schema["ready"] = True


@pytest_asyncio.fixture
async def pg_engine(pg_url: URL) -> AsyncIterator[AsyncEngine]:
    """Engine on a freshly emptied test database, pooled like the app's."""
    engine = create_async_engine(pg_url, echo=False, pool_size=10, max_overflow=20)
    track_connections(engine)
    try:
        await _reset_database(engine, pg_url)
        yield engine
    finally:
        # Bounded, so a connection whose server side has gone but whose
        # socket never closes cannot hold the run (see dispose_within).
        await dispose_within(engine)


@pytest.fixture
def pg_sessions(pg_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Session factory configured like app.db.engine.async_session_factory.

    Each session opened from it runs on its own connection, so concurrent
    callers see only what the others have committed.
    """
    return async_sessionmaker(pg_engine, class_=AsyncSession, expire_on_commit=False)


@pytest.fixture
def pg_seed(
    pg_sessions: async_sessionmaker[AsyncSession],
) -> Callable[..., Awaitable[list]]:
    """Insert rows and commit them, in a session of their own.

    ``await pg_seed(make_machine("m1"), make_machine("m2", pool="cold"))``

    The returned objects are detached. Read state back through a new
    session rather than from them.
    """

    async def seed(*rows) -> list:
        async with pg_sessions() as session:
            session.add_all(rows)
            await session.commit()
        return list(rows)

    return seed
