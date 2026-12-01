"""Scratch databases for the migration runner tests.

The runner tests drop and recreate tables, so they never use the tier's own
database: each test gets a freshly created one on the same server, under a
unique name ending in ``_test``, so that two runs against one server cannot
destroy each other's. Only a database the fixture itself created is dropped.
The tier's safety guard is applied to it both before connecting and after,
ahead of any DDL.
"""

import secrets
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from tests.pg.safety import (
    assert_migration_target,
    assert_test_database,
    effective_database,
    require_test_database,
)

SCRATCH_PREFIX = "fleet_migrate_"

# The schema the pre-migration app's create_all built. Production looks like this.
CREATE_ALL_SQL = Path(__file__).parent / "sql" / "create_all_f367f33.sql"

# Bounds how long a test's own statements wait for a lock, so that a
# connection left open fails the test instead of hanging it.
_LOCK_TIMEOUT = "5s"


def _engine(url: URL, **kwargs) -> AsyncEngine:
    return create_async_engine(url, poolclass=NullPool, **kwargs)


def scratch_database_url(tier_url: URL) -> URL:
    """A URL for a new scratch database on the same server as the tier's."""
    name = f"{SCRATCH_PREFIX}{secrets.token_hex(4)}_test"
    url = require_test_database(
        tier_url.set(database=name).render_as_string(hide_password=False)
    )
    assert effective_database(url) == name != effective_database(tier_url)
    return url


async def _admin_execute(tier_url: URL, statement: str) -> None:
    """Run database-level DDL from the tier's database, outside a transaction."""
    require_test_database(tier_url.render_as_string(hide_password=False))
    engine = _engine(tier_url, isolation_level="AUTOCOMMIT")
    try:
        async with engine.connect() as conn:
            await assert_test_database(conn)
            await conn.execute(text(statement))
    finally:
        await engine.dispose()


@asynccontextmanager
async def scratch_database(tier_url: URL) -> AsyncIterator[URL]:
    """Create an empty scratch database, and drop it again afterwards."""
    url = scratch_database_url(tier_url)
    # Fails, and so drops nothing, if the name is somehow taken.
    await _admin_execute(tier_url, f"CREATE DATABASE {url.database}")
    try:
        # As the runner will connect to it, before any test touches it.
        await assert_migration_target(url.render_as_string(hide_password=False))
        yield url
    finally:
        await _admin_execute(tier_url, f"DROP DATABASE {url.database} WITH (FORCE)")


@asynccontextmanager
async def connect(url: URL) -> AsyncIterator[AsyncConnection]:
    """A connection of its own to the scratch database, closed afterwards.

    The caller commits; anything uncommitted is rolled back.
    """
    engine = _engine(url)
    try:
        async with engine.connect() as conn:
            await assert_test_database(conn)
            await conn.rollback()
            yield conn
    finally:
        await engine.dispose()


async def execute_script(url: URL, sql: str) -> None:
    """Run several statements at once, in one implicit transaction."""
    engine = _engine(url)
    try:
        async with engine.connect() as conn:
            raw = await conn.get_raw_connection()
            driver = raw.driver_connection
            name = await driver.fetchval("SELECT current_database()")
            assert name == url.database and name.startswith(SCRATCH_PREFIX), name
            await driver.execute(f"SET lock_timeout = '{_LOCK_TIMEOUT}'")
            await driver.execute(sql)
    finally:
        await engine.dispose()


async def fetch(url: URL, sql: str) -> list[dict]:
    """The rows of a query, as dicts."""
    async with connect(url) as conn:
        result = await conn.execute(text(sql))
        return [dict(row) for row in result.mappings()]


async def table_names(url: URL) -> set[str]:
    rows = await fetch(url, "SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
    return {row["tablename"] for row in rows}


async def column_names(url: URL, table: str) -> set[str]:
    rows = await fetch(
        url,
        "SELECT column_name FROM information_schema.columns "
        f"WHERE table_schema = 'public' AND table_name = '{table}'",
    )
    return {row["column_name"] for row in rows}


async def revisions(url: URL) -> list[str] | None:
    """Rows of alembic_version; None when the table does not exist."""
    if "alembic_version" not in await table_names(url):
        return None
    return [row["version_num"] for row in await fetch(url, "SELECT version_num FROM alembic_version")]


async def table_rows(url: URL) -> dict[str, list[dict]]:
    """Every row of every table, in a stable order."""
    return {
        table: await fetch(url, f'SELECT * FROM "{table}" AS t ORDER BY t::text')
        for table in sorted(await table_names(url))
    }


async def database_picture(url: URL) -> dict:
    """Everything a failed run must leave alone: schema and data."""
    return {
        "columns": await fetch(
            url,
            "SELECT table_name, column_name, ordinal_position, data_type, "
            "character_maximum_length, is_nullable, column_default "
            "FROM information_schema.columns WHERE table_schema = 'public' "
            "ORDER BY table_name, ordinal_position",
        ),
        "indexes": await fetch(
            url,
            "SELECT tablename, indexname, indexdef FROM pg_indexes "
            "WHERE schemaname = 'public' ORDER BY tablename, indexname",
        ),
        "constraints": await fetch(
            url,
            "SELECT conrelid::regclass::text AS table_name, conname, "
            "pg_get_constraintdef(oid) AS definition FROM pg_constraint "
            "WHERE connamespace = 'public'::regnamespace ORDER BY 1, 2",
        ),
        "sequences": await fetch(
            url,
            "SELECT sequencename, last_value FROM pg_sequences "
            "WHERE schemaname = 'public' ORDER BY sequencename",
        ),
        # Includes alembic_version, so also whether it exists and what it holds.
        "rows": await table_rows(url),
    }
