"""The migration runner (app.db.migrate) against real Postgres.

Each test gets an empty scratch database of its own (tests/pg/scratch.py).
``migrate`` and Alembic's commands start event loops, so they run in threads.
"""

import asyncio
import os
import subprocess
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

import pytest
import pytest_asyncio
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from sqlalchemy import text
from sqlalchemy.engine import URL

import app.db.migrate as runner
from app.db.migrate import LockTimeout, MigrationResult, alembic_config, migrate
from app.db.models import Base
from tests.pg.scratch import (
    CREATE_ALL_SQL,
    column_names,
    connect,
    database_picture,
    execute_script,
    fetch,
    revisions,
    scratch_database,
    table_names,
    table_rows,
)

BACKEND_DIR = Path(__file__).resolve().parents[2]
HEAD = "0002"
BASELINE = "0001"

# Upper bound on anything that could block, so a regression fails the test
# instead of hanging the run.
TIMEOUT = 30.0

EMPTY_VERSION_TABLE = (
    "CREATE TABLE alembic_version (version_num varchar(32) NOT NULL PRIMARY KEY)"
)

# Rows as the pre-migration app would have written them.
SEED_SQL = """
INSERT INTO machines (id, pool, fly_app, region, size, image, ip, created_at,
                      destroyed_at, session_id, cost_cents, hot_since, total_hot_seconds)
VALUES
  ('m_hot', 'hot', 'fleet-browsers', 'iad', 'shared-cpu-2x', 'img:1', 'fdaa::1',
   '2026-01-02 03:04:05.000006', NULL, NULL, NULL, '2026-01-02 03:05:00', 42),
  ('m_gone', 'destroyed', 'fleet-browsers', 'ord', 'shared-cpu-2x', 'img:2', NULL,
   '2026-01-01 00:00:00', '2026-01-01 01:00:00', 's_old', 7, NULL, 3600);
INSERT INTO sessions (id, machine_id, status, api_key, ttl, created_at, expires_at,
                      released_at, release_reason)
VALUES ('s_old', 'm_gone', 'released', 'key', 600, '2026-01-01 00:10:00',
        '2026-01-01 00:20:00', '2026-01-01 00:15:00', 'client');
INSERT INTO session_extensions (session_id, extended_by, old_expires_at,
                                new_expires_at, created_at)
VALUES ('s_old', 60, '2026-01-01 00:19:00', '2026-01-01 00:20:00', '2026-01-01 00:12:00');
INSERT INTO machine_state_transitions (machine_id, from_state, to_state, reason, created_at)
VALUES ('m_gone', 'hot', 'destroyed', 'idle', '2026-01-01 01:00:00');
INSERT INTO pool_events (event_type, machine_id, session_id, details, created_at)
VALUES ('session_released', 'm_gone', 's_old', '{"a": 1}', '2026-01-01 00:15:00');
INSERT INTO boot_time_metrics (machine_id, region, start_requested_at, started_at,
                               health_ok_at, total_ms, created_at)
VALUES ('m_hot', 'iad', '2026-01-02 03:04:00', '2026-01-02 03:04:01',
        '2026-01-02 03:04:02', 2000, '2026-01-02 03:04:02');
"""

SEEDED_TABLES = (
    "machines",
    "sessions",
    "session_extensions",
    "machine_state_transitions",
    "pool_events",
    "boot_time_metrics",
)


@pytest_asyncio.fixture
async def scratch_url(pg_url: URL) -> AsyncIterator[URL]:
    """An empty database of this test's own."""
    async with scratch_database(pg_url) as url:
        yield url


def _dsn(url: URL) -> str:
    return url.render_as_string(hide_password=False)


async def _migrate(url: URL, **kwargs) -> MigrationResult:
    return await asyncio.wait_for(asyncio.to_thread(migrate, _dsn(url), **kwargs), TIMEOUT)


async def _alembic(url: URL, action, revision: str) -> None:
    await asyncio.wait_for(
        asyncio.to_thread(action, alembic_config(_dsn(url)), revision), TIMEOUT
    )


async def _cli(url: URL, *args: str) -> subprocess.CompletedProcess:
    """``python -m app.db.migrate`` with DATABASE_URL set to the scratch database."""
    assert url.database.endswith("_test")
    return await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-m", "app.db.migrate", *args],
        cwd=BACKEND_DIR,
        env={**os.environ, "DATABASE_URL": _dsn(url)},
        capture_output=True,
        text=True,
        timeout=TIMEOUT,
    )


async def _create_old_schema(url: URL, *, seed: bool = True) -> None:
    """A database as the pre-migration app left it: no alembic_version."""
    await execute_script(url, CREATE_ALL_SQL.read_text())
    if seed:
        await execute_script(url, SEED_SQL)


def _assert_old_rows_intact(before: dict, after: dict) -> None:
    for table in SEEDED_TABLES:
        assert before[table], f"nothing seeded in {table}"
        expected = before[table]
        if table == "machines":
            expected = [{**row, "generation": 0, "state_changed_at": None} for row in expected]
        key = lambda row: str(row["id"])  # noqa: E731
        assert sorted(after[table], key=key) == sorted(expected, key=key), table


# --- 1. Empty database ------------------------------------------------------


def _model_differences(sync_conn) -> list:
    context = MigrationContext.configure(
        sync_conn, opts={"compare_type": True, "compare_server_default": True}
    )
    return compare_metadata(context, Base.metadata)


async def test_empty_database_is_created_at_head(scratch_url):
    result = await _migrate(scratch_url)

    assert result == MigrationResult(action="created", attempts=1)
    assert await revisions(scratch_url) == [HEAD]
    assert await table_names(scratch_url) == set(Base.metadata.tables) | {"alembic_version"}
    # What `alembic check` would report.
    async with connect(scratch_url) as conn:
        assert await conn.run_sync(_model_differences) == []


async def test_second_run_on_a_migrated_database_changes_nothing(scratch_url):
    await _migrate(scratch_url)
    before = await database_picture(scratch_url)

    result = await _migrate(scratch_url)

    assert result.action == "upgraded"
    assert await database_picture(scratch_url) == before


async def test_database_at_the_baseline_revision_is_upgraded(scratch_url):
    await _alembic(scratch_url, command.upgrade, BASELINE)

    result = await _migrate(scratch_url)

    assert result == MigrationResult(action="upgraded", attempts=1)
    assert await revisions(scratch_url) == [HEAD]
    assert "worker_leases" in await table_names(scratch_url)


# --- 2 and 3. Adoption ------------------------------------------------------


@pytest.mark.parametrize(
    "version_table", [False, True], ids=["no-version-table", "empty-version-table"]
)
async def test_unversioned_baseline_database_is_adopted_with_rows_intact(
    scratch_url, version_table
):
    await _create_old_schema(scratch_url)
    if version_table:
        await execute_script(scratch_url, EMPTY_VERSION_TABLE)
    before = await table_rows(scratch_url)

    result = await _migrate(scratch_url)

    assert result == MigrationResult(action="adopted", attempts=1)
    assert await revisions(scratch_url) == [HEAD]
    assert "worker_leases" in await table_names(scratch_url)
    _assert_old_rows_intact(before, await table_rows(scratch_url))
    async with connect(scratch_url) as conn:
        assert await conn.run_sync(_model_differences) == []


async def test_previous_release_can_still_insert_machines_after_upgrade(scratch_url):
    await _create_old_schema(scratch_url, seed=False)
    await _migrate(scratch_url)

    # The old code names neither generation nor state_changed_at.
    await execute_script(
        scratch_url,
        "INSERT INTO machines (id, pool, fly_app, region, size, image, created_at, "
        "total_hot_seconds) VALUES ('m_new', 'cold', 'a', 'iad', 's', 'i', now(), 0)",
    )

    assert await fetch(scratch_url, "SELECT generation, state_changed_at FROM machines") == [
        {"generation": 0, "state_changed_at": None}
    ]


# --- 4. Drift ---------------------------------------------------------------

# id: (statements applied to the old schema, text the runner must print)
DRIFTS = {
    "dropped-column": (
        "ALTER TABLE machines DROP COLUMN total_hot_seconds",
        "missing column machines.total_hot_seconds",
    ),
    "extra-head-column": (
        "ALTER TABLE machines ADD COLUMN generation integer NOT NULL DEFAULT 0",
        "unexpected column machines.generation",
    ),
    "changed-type": (
        "ALTER TABLE sessions ALTER COLUMN release_reason TYPE text",
        "column sessions.release_reason is TEXT NULL, expected VARCHAR(50) NULL",
    ),
    "changed-length": (
        "ALTER TABLE machines ALTER COLUMN region TYPE varchar(20)",
        "column machines.region is VARCHAR(20) NOT NULL, expected VARCHAR(10) NOT NULL",
    ),
    "changed-nullability": (
        "ALTER TABLE sessions ALTER COLUMN ttl DROP NOT NULL",
        "column sessions.ttl is INTEGER NULL, expected INTEGER NOT NULL",
    ),
    "dropped-index": (
        "DROP INDEX ix_sessions_status",
        "missing index ix_sessions_status on sessions",
    ),
    "index-on-other-column": (
        "DROP INDEX ix_machines_pool; CREATE INDEX ix_machines_pool ON machines (region)",
        "index ix_machines_pool on machines is (region), expected (pool)",
    ),
    "dropped-primary-key": (
        "ALTER TABLE pool_events DROP CONSTRAINT pool_events_pkey",
        "primary key of pool_events is",
    ),
    "dropped-foreign-key": (
        "ALTER TABLE session_extensions DROP CONSTRAINT session_extensions_session_id_fkey",
        "missing foreign key on session_extensions",
    ),
    "missing-table": (
        "DROP TABLE boot_time_metrics",
        "missing table boot_time_metrics",
    ),
    "extra-head-table": (
        "CREATE TABLE worker_leases (name varchar(50) PRIMARY KEY, "
        "holder varchar(100) NOT NULL, expires_at timestamp NOT NULL)",
        "unexpected table worker_leases",
    ),
}


async def _assert_refused_for_drift(url: URL, expected_line: str) -> None:
    before = await database_picture(url)

    completed = await _cli(url)

    output = completed.stdout + completed.stderr
    assert completed.returncode == 3, output
    assert expected_line in output
    assert await database_picture(url) == before


@pytest.mark.parametrize("change, expected_line", DRIFTS.values(), ids=DRIFTS.keys())
async def test_drifted_schema_is_refused_and_left_unchanged(scratch_url, change, expected_line):
    await _create_old_schema(scratch_url)
    await execute_script(scratch_url, change)

    await _assert_refused_for_drift(scratch_url, expected_line)


async def test_drifted_schema_with_empty_version_table_is_refused(scratch_url):
    await _create_old_schema(scratch_url)
    change, expected_line = DRIFTS["dropped-column"]
    await execute_script(scratch_url, f"{change}; {EMPTY_VERSION_TABLE}")

    await _assert_refused_for_drift(scratch_url, expected_line)
    assert await revisions(scratch_url) == []


# --- 5. Unrecognised revision -----------------------------------------------


@pytest.mark.parametrize(
    "recorded", [("feedface",), (HEAD, "feedface")], ids=["only-unknown", "known-and-unknown"]
)
async def test_unrecognised_revision_is_refused_and_left_unchanged(scratch_url, recorded):
    await _create_old_schema(scratch_url)
    values = ", ".join(f"('{revision}')" for revision in recorded)
    await execute_script(
        scratch_url,
        f"{EMPTY_VERSION_TABLE}; INSERT INTO alembic_version VALUES {values}",
    )
    before = await database_picture(scratch_url)

    completed = await _cli(scratch_url)

    output = completed.stdout + completed.stderr
    assert completed.returncode == 4, output
    assert "feedface" in output
    assert await database_picture(scratch_url) == before


# --- 6 and 7. Locks ---------------------------------------------------------


@asynccontextmanager
async def _holding_lock_on_machines(url: URL):
    """Another transaction that has read machines and not finished.

    Yields a coroutine function that ends it. It is also ended on exit.
    """
    async with connect(url) as conn:
        await conn.execute(text("LOCK TABLE machines IN ACCESS SHARE MODE"))
        try:
            yield conn.rollback
        finally:
            await conn.rollback()


async def _assert_still_at_baseline(url: URL) -> None:
    assert await revisions(url) == [BASELINE]
    assert "worker_leases" not in await table_names(url)
    assert not {"generation", "state_changed_at"} & await column_names(url, "machines")


@pytest.fixture
def first_failed_attempt(monkeypatch) -> asyncio.Event:
    """Set when an attempt of the runner has raised."""
    failed = asyncio.Event()
    attempt = runner._migrate_once

    def reporting(*args):
        try:
            return attempt(*args)
        except Exception:
            loop.call_soon_threadsafe(failed.set)
            raise

    loop = asyncio.get_event_loop()
    monkeypatch.setattr(runner, "_migrate_once", reporting)
    return failed


async def _migrate_while_locked_then_release(url: URL, failed: asyncio.Event, while_locked):
    """Run the runner against a held lock; release it after one failed attempt."""
    async with _holding_lock_on_machines(url) as release:
        run = asyncio.create_task(
            asyncio.to_thread(
                migrate, _dsn(url), lock_timeout="500ms", attempts=20, retry_delay=0.1
            )
        )
        try:
            # Fails here if the runner waits for the lock instead of giving up.
            await asyncio.wait_for(failed.wait(), 10)
            assert not run.done()
            await while_locked()
        finally:
            await release()
            # Let the thread finish before the database is dropped.
            await asyncio.wait({run}, timeout=TIMEOUT)
    return await asyncio.wait_for(run, TIMEOUT)


async def test_runner_retries_while_a_lock_is_held_and_then_succeeds(
    scratch_url, first_failed_attempt
):
    await _alembic(scratch_url, command.upgrade, BASELINE)

    result = await _migrate_while_locked_then_release(
        scratch_url,
        first_failed_attempt,
        lambda: _assert_still_at_baseline(scratch_url),
    )

    assert result.action == "upgraded"
    assert result.attempts >= 2
    assert await revisions(scratch_url) == [HEAD]
    assert "generation" in await column_names(scratch_url, "machines")


async def test_adoption_survives_a_held_lock(scratch_url, first_failed_attempt):
    """The first production run: unversioned, with a worker mid-transaction."""
    await _create_old_schema(scratch_url)
    before = await table_rows(scratch_url)

    async def nothing_added():
        # The stamp shares the failed attempt's transaction: still unversioned.
        assert await revisions(scratch_url) is None
        assert "worker_leases" not in await table_names(scratch_url)
        assert "generation" not in await column_names(scratch_url, "machines")

    result = await _migrate_while_locked_then_release(
        scratch_url, first_failed_attempt, nothing_added
    )

    assert result.action == "adopted"
    assert result.attempts >= 2
    assert await revisions(scratch_url) == [HEAD]
    _assert_old_rows_intact(before, await table_rows(scratch_url))


async def test_adoption_that_never_gets_its_lock_leaves_the_database_unversioned(scratch_url):
    await _create_old_schema(scratch_url)
    before = await database_picture(scratch_url)

    async with _holding_lock_on_machines(scratch_url) as release:
        run = asyncio.create_task(
            asyncio.to_thread(
                migrate, _dsn(scratch_url), lock_timeout="300ms", attempts=2, retry_delay=0.05
            )
        )
        try:
            done, _ = await asyncio.wait({run}, timeout=15)
            assert done, "the runner is still waiting for the lock"
        finally:
            await release()
            await asyncio.wait({run}, timeout=TIMEOUT)

    with pytest.raises(LockTimeout):
        run.result()
    # Not even stamped: the next run starts from the same state.
    assert await revisions(scratch_url) is None
    assert await database_picture(scratch_url) == before


async def test_lock_never_released_raises_lock_timeout_and_changes_nothing(scratch_url):
    await _alembic(scratch_url, command.upgrade, BASELINE)
    before = await database_picture(scratch_url)

    async with _holding_lock_on_machines(scratch_url) as release:
        run = asyncio.create_task(
            asyncio.to_thread(
                migrate, _dsn(scratch_url), lock_timeout="300ms", attempts=3, retry_delay=0.05
            )
        )
        try:
            done, _ = await asyncio.wait({run}, timeout=15)
            assert done, "the runner is still waiting for the lock"
        finally:
            await release()
            await asyncio.wait({run}, timeout=TIMEOUT)

    with pytest.raises(LockTimeout, match="any of 3 attempts"):
        run.result()
    await _assert_still_at_baseline(scratch_url)
    assert await database_picture(scratch_url) == before


async def test_lock_never_released_makes_the_cli_exit_5(scratch_url):
    await _alembic(scratch_url, command.upgrade, BASELINE)

    async with _holding_lock_on_machines(scratch_url):
        completed = await _cli(
            scratch_url, "--lock-timeout", "300ms", "--attempts", "2", "--retry-delay", "0.05"
        )

    output = completed.stdout + completed.stderr
    assert completed.returncode == 5, output
    assert "attempt 1 of 2" in output
    assert "any of 2 attempts" in output
    await _assert_still_at_baseline(scratch_url)


# --- 8. pool_config seeding -------------------------------------------------

POOL_ENV = {
    "DESIRED_POOL_SIZE": "7",
    "WARM_POOL_MIN": "3",
    "MAX_BURST_SIZE": "11",
    "DEFAULT_REGION": "fra",
    "MACHINE_SIZE": "performance-4x",
    "MACHINE_MEMORY_MB": "8192",
    # Must not be copied into the row.
    "BROWSER_IMAGE": "registry.example/browser:from-env",
}


@pytest.fixture
def pool_env(monkeypatch) -> None:
    for name, value in POOL_ENV.items():
        monkeypatch.setenv(name, value)


@pytest.mark.parametrize("old_schema", [False, True], ids=["empty-database", "adopted"])
async def test_missing_pool_config_row_is_seeded_from_the_environment(
    scratch_url, pool_env, old_schema
):
    if old_schema:
        await _create_old_schema(scratch_url, seed=False)

    await _migrate(scratch_url)

    (row,) = await fetch(scratch_url, "SELECT * FROM pool_config")
    assert row.pop("updated_at") is not None
    assert row == {
        "id": 1,
        "desired_pool_size": 7,
        "warm_pool_min": 3,
        "max_burst_size": 11,
        "default_region": "fra",
        "machine_size": "performance-4x",
        "machine_memory_mb": 8192,
        "browser_image": "",
        "paused": False,
    }


async def test_existing_pool_config_row_is_left_untouched(scratch_url, pool_env):
    await _create_old_schema(scratch_url, seed=False)
    await execute_script(
        scratch_url,
        "INSERT INTO pool_config VALUES (1, 99, 98, 97, 'syd', 'custom-size', 4096, "
        "'custom:image', true, '2025-05-05 05:05:05.000005')",
    )

    await _migrate(scratch_url)

    assert await fetch(scratch_url, "SELECT * FROM pool_config") == [
        {
            "id": 1,
            "desired_pool_size": 99,
            "warm_pool_min": 98,
            "max_burst_size": 97,
            "default_region": "syd",
            "machine_size": "custom-size",
            "machine_memory_mb": 4096,
            "browser_image": "custom:image",
            "paused": True,
            "updated_at": datetime(2025, 5, 5, 5, 5, 5, 5),
        }
    ]


# --- 9. Downgrade -----------------------------------------------------------


async def test_downgrade_to_baseline_keeps_the_pool_config_row(scratch_url):
    await _migrate(scratch_url)
    before = await fetch(scratch_url, "SELECT * FROM pool_config")
    assert len(before) == 1

    await _alembic(scratch_url, command.downgrade, BASELINE)

    await _assert_still_at_baseline(scratch_url)
    assert await fetch(scratch_url, "SELECT * FROM pool_config") == before
