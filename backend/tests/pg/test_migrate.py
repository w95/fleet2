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
import sqlalchemy as sa
from alembic import command, op
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import event, text
from sqlalchemy.engine import URL, Engine
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

import app.db.migrate as runner
from app.db.migrate import (
    MIGRATION_LOCK_KEY,
    LockTimeout,
    MigrationResult,
    PostconditionFailed,
    StateChanged,
    UnsupportedServer,
    alembic_config,
    check,
    migrate,
)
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


async def test_second_run_on_a_migrated_database_changes_nothing(scratch_url, monkeypatch):
    await _migrate(scratch_url)
    before = await database_picture(scratch_url)

    def not_expected(*args, **kwargs):
        raise AssertionError("Alembic was called for a database already at head")

    monkeypatch.setattr(runner.command, "upgrade", not_expected)
    result = await _migrate(scratch_url)

    assert result == MigrationResult(action="current", attempts=1)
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


async def test_identity_primary_key_is_accepted_for_adoption(scratch_url):
    await _create_old_schema(scratch_url)
    await execute_script(
        scratch_url,
        "ALTER TABLE pool_events ALTER COLUMN id DROP DEFAULT;"
        "DROP SEQUENCE pool_events_id_seq;"
        "ALTER TABLE pool_events ALTER COLUMN id "
        "ADD GENERATED BY DEFAULT AS IDENTITY (START WITH 100)",
    )
    before = await table_rows(scratch_url)

    result = await _migrate(scratch_url)

    assert result.action == "adopted"
    assert await revisions(scratch_url) == [HEAD]
    _assert_old_rows_intact(before, await table_rows(scratch_url))


# --- Non-default search path ------------------------------------------------


@pytest.mark.parametrize(
    "start, action",
    [("old", "adopted"), ("old-empty-version-table", "adopted"), ("baseline", "upgraded")],
)
async def test_tables_are_found_through_the_search_path(scratch_url, start, action):
    """The tables are in public, behind an empty schema earlier in the path."""
    if start == "baseline":
        await _alembic(scratch_url, command.upgrade, BASELINE)
    else:
        await _create_old_schema(scratch_url)
        if start == "old-empty-version-table":
            await execute_script(scratch_url, EMPTY_VERSION_TABLE)
    before = await table_rows(scratch_url)
    # Affects connections made from now on, the runner's included.
    await execute_script(
        scratch_url,
        "CREATE SCHEMA frontline;"
        f"ALTER DATABASE {scratch_url.database} SET search_path = frontline, public",
    )

    checked = await _cli(scratch_url, "--check")
    assert checked.returncode == 0, checked.stdout + checked.stderr
    assert checked.stderr.strip().endswith(f"check: {action}"), checked.stderr

    result = await _migrate(scratch_url)

    assert result == MigrationResult(action=action, attempts=1)
    schemas = {
        row["tablename"]: row["schemaname"]
        for row in await fetch(
            scratch_url,
            "SELECT schemaname, tablename FROM pg_tables "
            "WHERE schemaname IN ('public', 'frontline')",
        )
    }
    # Unqualified CREATEs land in the first schema of the path; an existing
    # version table is used where it is.
    assert schemas["worker_leases"] == "frontline"
    assert schemas["alembic_version"] == ("frontline" if start == "old" else "public")
    assert schemas["machines"] == "public"
    assert await fetch(scratch_url, "SELECT version_num FROM alembic_version") == [
        {"version_num": HEAD}
    ]
    if start != "baseline":
        _assert_old_rows_intact(before, await table_rows(scratch_url))
    assert (await _migrate(scratch_url)).action == "current"


# --- 4. Drift ---------------------------------------------------------------

def _recreate_transitions_fk(options: str, target: str = "machines") -> str:
    name = "machine_state_transitions_machine_id_fkey"
    return (
        f"ALTER TABLE machine_state_transitions DROP CONSTRAINT {name};"
        f"ALTER TABLE machine_state_transitions ADD CONSTRAINT {name} "
        f"FOREIGN KEY (machine_id) REFERENCES {target}(id) {options}"
    )


def _recreate_pool_index(definition: str) -> str:
    return f"DROP INDEX ix_machines_pool; CREATE INDEX ix_machines_pool ON machines {definition}"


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
        "index ix_machines_pool on machines is USING btree (region), expected USING btree (pool)",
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
    # Server defaults.
    "serial-default-dropped": (
        "ALTER TABLE pool_events ALTER COLUMN id DROP DEFAULT",
        "column pool_events.id is INTEGER NOT NULL, "
        "expected INTEGER NOT NULL, auto-increment (owned sequence or identity)",
    ),
    "sequence-not-owned": (
        "ALTER SEQUENCE pool_events_id_seq OWNED BY NONE",
        "column pool_events.id is INTEGER NOT NULL DEFAULT nextval(",
    ),
    "server-default-added": (
        "ALTER TABLE machines ALTER COLUMN total_hot_seconds SET DEFAULT 0",
        "column machines.total_hot_seconds is INTEGER NOT NULL DEFAULT 0, "
        "expected INTEGER NOT NULL",
    ),
    # Foreign key options.
    "fk-on-delete": (
        _recreate_transitions_fk("ON DELETE CASCADE"),
        "ON DELETE CASCADE ON UPDATE NO ACTION MATCH SIMPLE NOT DEFERRABLE",
    ),
    "fk-on-update": (
        _recreate_transitions_fk("ON UPDATE CASCADE"),
        "ON DELETE NO ACTION ON UPDATE CASCADE MATCH SIMPLE NOT DEFERRABLE",
    ),
    "fk-deferrable": (
        _recreate_transitions_fk("DEFERRABLE INITIALLY DEFERRED"),
        "MATCH SIMPLE DEFERRABLE INITIALLY DEFERRED",
    ),
    "fk-not-valid": (
        _recreate_transitions_fk("NOT VALID"),
        "NOT DEFERRABLE NOT VALID",
    ),
    # Index method, ordering, operator class, collation, validity.
    "index-hash": (
        _recreate_pool_index("USING hash (pool)"),
        "index ix_machines_pool on machines is USING hash (pool), expected USING btree (pool)",
    ),
    "index-descending": (
        _recreate_pool_index("(pool DESC)"),
        "index ix_machines_pool on machines is USING btree (pool) with expressions or non-default",
    ),
    "index-operator-class": (
        _recreate_pool_index("(pool varchar_pattern_ops)"),
        "index ix_machines_pool on machines is USING btree (pool) with expressions or non-default",
    ),
    "index-collation": (
        _recreate_pool_index('(pool COLLATE "C")'),
        "index ix_machines_pool on machines is USING btree (pool) with expressions or non-default",
    ),
    "index-invalid": (
        # What a failed CREATE INDEX CONCURRENTLY leaves behind.
        "UPDATE pg_index SET indisvalid = false "
        "WHERE indexrelid = 'ix_sessions_status'::regclass",
        "index ix_sessions_status on sessions is USING btree (status) (INVALID)",
    ),
    # Other objects on baseline tables.
    "unique-constraint": (
        "ALTER TABLE machines ADD CONSTRAINT uq_machines_ip UNIQUE (ip)",
        "unexpected constraint uq_machines_ip: UNIQUE (ip) on machines",
    ),
    "check-constraint": (
        "ALTER TABLE sessions ADD CONSTRAINT ck_ttl CHECK (ttl > 0)",
        "unexpected constraint ck_ttl: CHECK ((ttl > 0)) on sessions",
    ),
    "user-trigger": (
        "CREATE FUNCTION keep() RETURNS trigger LANGUAGE plpgsql AS "
        "$$ BEGIN RETURN NEW; END $$;"
        "CREATE TRIGGER tr_keep BEFORE INSERT ON machines "
        "FOR EACH ROW EXECUTE FUNCTION keep()",
        "unexpected trigger tr_keep: ",
    ),
    "rule": (
        "CREATE RULE r_ignore AS ON DELETE TO pool_events DO INSTEAD NOTHING",
        "unexpected rule r_ignore: ",
    ),
    "row-level-security": (
        "ALTER TABLE sessions ENABLE ROW LEVEL SECURITY",
        "unexpected row-level security enabled on sessions",
    ),
    "forced-row-level-security": (
        "ALTER TABLE sessions FORCE ROW LEVEL SECURITY",
        "unexpected row-level security forced on sessions",
    ),
    "policy": (
        "CREATE POLICY p_all ON sessions USING (true)",
        "unexpected policy p_all on sessions",
    ),
    "unlogged-table": (
        "ALTER TABLE boot_time_metrics SET UNLOGGED",
        "unexpected persistence 'u' instead of a permanent table on boot_time_metrics",
    ),
    # A foreign key to a same-named table in another schema.
    "fk-other-schema": (
        "CREATE SCHEMA archive;"
        "CREATE TABLE archive.machines (id varchar(50) PRIMARY KEY);"
        "TRUNCATE machine_state_transitions;" + _recreate_transitions_fk("", "archive.machines"),
        "unexpected foreign key on machine_state_transitions: "
        "(machine_id) REFERENCES archive.machines(id) ",
    ),
    # Inheritance and partitioning.
    "inheritance-child": (
        "CREATE TABLE machines_archive () INHERITS (machines)",
        "unexpected inheritance child machines_archive on machines",
    ),
    "inherits-from-parent": (
        "CREATE TABLE events_base (details text); ALTER TABLE pool_events INHERIT events_base",
        "unexpected inherits from events_base on pool_events",
    ),
    "partitioned-table": (
        "DROP TABLE pool_events;"
        "CREATE TABLE pool_events (id serial NOT NULL, event_type varchar(50) NOT NULL, "
        "machine_id varchar(50), session_id varchar(50), details text, "
        "created_at timestamp NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id);"
        "CREATE INDEX ix_pool_events_event_type ON pool_events (event_type)",
        "unexpected relation kind 'p' instead of an ordinary table on pool_events",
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


LOCK_MACHINES = "LOCK TABLE machines IN ACCESS SHARE MODE"


@asynccontextmanager
async def _holding(url: URL, statement: str = LOCK_MACHINES):
    """Another transaction that has run ``statement`` and not finished.

    By default, one that has read machines. Yields a coroutine function that
    ends it. It is also ended on exit.
    """
    async with connect(url) as conn:
        await conn.execute(text(statement))
        try:
            yield conn.rollback
        finally:
            await conn.rollback()


@asynccontextmanager
async def _runner_thread(url: URL, **kwargs):
    """``migrate`` running in a thread, joined on exit.

    Release whatever blocks it before leaving the block, in a ``finally``
    inside it, so the thread is gone before the database is dropped.
    """
    run = asyncio.create_task(asyncio.to_thread(migrate, _dsn(url), **kwargs))
    try:
        yield run
    finally:
        done, _ = await asyncio.wait({run}, timeout=TIMEOUT)
        assert done, "the runner thread did not finish"


async def _wait_until_lock_wait(url: URL, condition: str, backends: int = 1) -> None:
    """Wait until ``backends`` of this database's backends wait for a lock.

    ``condition`` filters pg_locks (l) joined with pg_stat_activity (a). Each
    look is a transaction of its own: those views are frozen within one.
    """
    query = text(
        "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid) "
        f"WHERE NOT l.granted AND a.datname = current_database() AND {condition}"
    )
    engine = create_async_engine(url, poolclass=NullPool, isolation_level="AUTOCOMMIT")
    try:
        async with engine.connect() as conn:
            async with asyncio.timeout(10):
                while (await conn.execute(query)).scalar_one() < backends:
                    await asyncio.sleep(0.02)
    finally:
        await engine.dispose()


async def _assert_still_at_baseline(url: URL) -> None:
    assert await revisions(url) == [BASELINE]
    assert "worker_leases" not in await table_names(url)
    assert not {"generation", "state_changed_at"} & await column_names(url, "machines")


@pytest.fixture
def first_failed_attempt(monkeypatch) -> asyncio.Event:
    """Set when an attempt of the runner has raised; ``errors`` collects them."""
    failed = asyncio.Event()
    failed.errors = []
    attempt = runner._migrate_once

    def reporting(*args):
        try:
            return attempt(*args)
        except Exception as exc:
            failed.errors.append(exc)
            loop.call_soon_threadsafe(failed.set)
            raise

    loop = asyncio.get_event_loop()
    monkeypatch.setattr(runner, "_migrate_once", reporting)
    return failed


async def _migrate_while_locked_then_release(
    url: URL, failed: asyncio.Event, while_locked, statement: str = LOCK_MACHINES
):
    """Run the runner against a held lock; release it after one failed attempt."""
    async with _holding(url, statement) as release:
        async with _runner_thread(
            url, lock_timeout="500ms", attempts=20, retry_delay=0.1
        ) as run:
            try:
                # Fails here if the runner does not give up on the held lock.
                await asyncio.wait_for(failed.wait(), 10)
                assert not run.done()
                await while_locked()
            finally:
                await release()
    return run.result()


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

    async with _holding(scratch_url) as release:
        async with _runner_thread(
            scratch_url, lock_timeout="300ms", attempts=2, retry_delay=0.05
        ) as run:
            try:
                done, _ = await asyncio.wait({run}, timeout=15)
                assert done, "the runner is still waiting for the lock"
            finally:
                await release()

    with pytest.raises(LockTimeout):
        run.result()
    # Not even stamped: the next run starts from the same state.
    assert await revisions(scratch_url) is None
    assert await database_picture(scratch_url) == before


async def test_lock_never_released_raises_lock_timeout_and_changes_nothing(scratch_url):
    await _alembic(scratch_url, command.upgrade, BASELINE)
    before = await database_picture(scratch_url)

    async with _holding(scratch_url) as release:
        async with _runner_thread(
            scratch_url, lock_timeout="300ms", attempts=3, retry_delay=0.05
        ) as run:
            try:
                done, _ = await asyncio.wait({run}, timeout=15)
                assert done, "the runner is still waiting for the lock"
            finally:
                await release()

    with pytest.raises(LockTimeout, match="any of 3 attempts"):
        run.result()
    await _assert_still_at_baseline(scratch_url)
    assert await database_picture(scratch_url) == before


async def test_lock_never_released_makes_the_cli_exit_5(scratch_url):
    await _alembic(scratch_url, command.upgrade, BASELINE)

    async with _holding(scratch_url):
        completed = await _cli(
            scratch_url, "--lock-timeout", "300ms", "--attempts", "2", "--retry-delay", "0.05"
        )

    output = completed.stdout + completed.stderr
    assert completed.returncode == 5, output
    assert "attempt 1 of 2" in output
    assert "any of 2 attempts" in output
    await _assert_still_at_baseline(scratch_url)


# --- Locks beyond the first ALTER -------------------------------------------


async def test_lock_on_version_table_stops_the_adoption(
    scratch_url, first_failed_attempt
):
    await _create_old_schema(scratch_url)
    await execute_script(scratch_url, EMPTY_VERSION_TABLE)
    before = await database_picture(scratch_url)

    async def still_unversioned():
        assert await database_picture(scratch_url) == before

    result = await _migrate_while_locked_then_release(
        scratch_url,
        first_failed_attempt,
        still_unversioned,
        "LOCK TABLE alembic_version IN SHARE MODE",
    )

    assert "LOCK TABLE alembic_version" in str(first_failed_attempt.errors[0])
    assert result.action == "adopted"
    assert result.attempts >= 2
    assert await revisions(scratch_url) == [HEAD]


async def test_locked_version_row_stops_the_upgrade_before_it_changes_anything(
    scratch_url, first_failed_attempt
):
    await _alembic(scratch_url, command.upgrade, BASELINE)
    before = await database_picture(scratch_url)

    async def nothing_changed():
        await _assert_still_at_baseline(scratch_url)
        assert await fetch(scratch_url, "SELECT * FROM pool_config") == []
        assert await database_picture(scratch_url) == before

    result = await _migrate_while_locked_then_release(
        scratch_url,
        first_failed_attempt,
        nothing_changed,
        "SELECT * FROM alembic_version FOR UPDATE",
    )

    assert "FROM alembic_version FOR UPDATE" in str(first_failed_attempt.errors[0])
    assert result.action == "upgraded"
    assert result.attempts >= 2
    assert await revisions(scratch_url) == [HEAD]
    assert len(await fetch(scratch_url, "SELECT * FROM pool_config")) == 1


# id: (database at 0001 or unversioned with an empty version table, blocker)
VERSION_TABLE_BLOCKERS = {
    "adoption-table-lock": ("old", "LOCK TABLE alembic_version IN SHARE MODE"),
    "upgrade-table-lock": ("baseline", "LOCK TABLE alembic_version IN SHARE MODE"),
    "upgrade-row-lock": ("baseline", "SELECT * FROM alembic_version FOR UPDATE"),
}


@pytest.mark.parametrize(
    "start, blocker", VERSION_TABLE_BLOCKERS.values(), ids=VERSION_TABLE_BLOCKERS.keys()
)
async def test_waiting_on_the_version_table_holds_nothing_on_machines(
    scratch_url, start, blocker
):
    if start == "baseline":
        await _alembic(scratch_url, command.upgrade, BASELINE)
    else:
        await _create_old_schema(scratch_url)
        await execute_script(scratch_url, EMPTY_VERSION_TABLE)

    async with _holding(scratch_url, blocker) as release:
        async with _runner_thread(scratch_url, lock_timeout="10s", attempts=1) as run:
            try:
                await _wait_until_lock_wait(scratch_url, "a.query LIKE '%alembic_version%'")
                held = await fetch(
                    scratch_url,
                    "SELECT l.mode FROM pg_locks l "
                    "WHERE l.relation = 'public.machines'::regclass AND l.pid IN "
                    "(SELECT pid FROM pg_locks WHERE NOT granted)",
                )
                assert held == []
                async with connect(scratch_url) as reader:
                    await reader.execute(text("SET LOCAL statement_timeout = '2s'"))
                    await reader.execute(text("SELECT * FROM machines"))
                assert not run.done()
            finally:
                await release()

    assert run.result().attempts == 1
    assert await revisions(scratch_url) == [HEAD]


# --- Postcondition -----------------------------------------------------------


async def test_rewritten_stamp_that_skips_a_migration_is_rolled_back(scratch_url):
    """A trigger turns the stamp of 0001 into 0002, so 0002 never runs."""
    await _create_old_schema(scratch_url)
    await execute_script(
        scratch_url,
        f"{EMPTY_VERSION_TABLE};"
        "CREATE FUNCTION skip_ahead() RETURNS trigger LANGUAGE plpgsql AS "
        "$$ BEGIN NEW.version_num := '0002'; RETURN NEW; END $$;"
        "CREATE TRIGGER tr_skip BEFORE INSERT ON alembic_version "
        "FOR EACH ROW EXECUTE FUNCTION skip_ahead()",
    )
    before = await database_picture(scratch_url)

    completed = await _cli(scratch_url)

    output = completed.stdout + completed.stderr
    assert completed.returncode == 7, output
    assert "table worker_leases is missing" in output
    assert "column machines.generation is missing" in output
    assert "column machines.state_changed_at is missing" in output
    assert await database_picture(scratch_url) == before


def _lose_column(monkeypatch) -> None:
    add_column = op.add_column

    def skipping(table, column, **kwargs):
        if column.name != "generation":
            add_column(table, column, **kwargs)

    monkeypatch.setattr(op, "add_column", skipping)


def _lose_table(monkeypatch) -> None:
    monkeypatch.setattr(op, "create_table", lambda *args, **kwargs: None)


def _change_column(name: str, **changes):
    def apply(monkeypatch) -> None:
        add_column = op.add_column

        def altered(table, column, **kwargs):
            if column.name == name:
                column = sa.Column(
                    name,
                    changes.get("type_", column.type),
                    nullable=changes.get("nullable", column.nullable),
                    server_default=column.server_default,
                )
            add_column(table, column, **kwargs)

        monkeypatch.setattr(op, "add_column", altered)

    return apply


def _lose_revision(monkeypatch) -> None:
    postcondition = runner._postcondition

    def rewound(script):
        verify = postcondition(script)

        def after(conn):
            conn.execute(text("UPDATE alembic_version SET version_num = '0001'"))
            verify(conn)

        return after

    monkeypatch.setattr(runner, "_postcondition", rewound)


# id: (how the migration is made to go wrong, what the error must name)
BROKEN_MIGRATIONS = {
    "column-skipped": (_lose_column, "column machines.generation is missing"),
    "table-skipped": (_lose_table, "table worker_leases is missing"),
    "wrong-type": (
        _change_column("state_changed_at", type_=sa.Text()),
        "column machines.state_changed_at is TEXT NULL, "
        "expected TIMESTAMP WITHOUT TIME ZONE NULL",
    ),
    "wrong-nullability": (
        _change_column("generation", nullable=True),
        "column machines.generation is INTEGER NULL, expected INTEGER NOT NULL",
    ),
    "revision-not-head": (_lose_revision, "alembic_version is 0001, expected 0002"),
}


@pytest.mark.parametrize(
    "sabotage, named", BROKEN_MIGRATIONS.values(), ids=BROKEN_MIGRATIONS.keys()
)
async def test_migration_that_does_not_produce_the_schema_is_rolled_back(
    scratch_url, monkeypatch, sabotage, named
):
    await _alembic(scratch_url, command.upgrade, BASELINE)
    before = await database_picture(scratch_url)
    sabotage(monkeypatch)

    with pytest.raises(PostconditionFailed) as raised:
        await _migrate(scratch_url)

    assert raised.value.exit_code == 7
    assert named in str(raised.value)
    assert await database_picture(scratch_url) == before


async def test_extra_index_and_column_do_not_fail_the_postcondition(scratch_url):
    await _alembic(scratch_url, command.upgrade, BASELINE)
    await execute_script(
        scratch_url,
        "CREATE INDEX ix_operator ON machines (region);"
        "ALTER TABLE sessions ADD COLUMN note text",
    )

    completed = await _cli(scratch_url)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert await revisions(scratch_url) == [HEAD]
    assert "generation" in await column_names(scratch_url, "machines")
    assert "note" in await column_names(scratch_url, "sessions")


# --- Unsupported server ------------------------------------------------------


@pytest.mark.parametrize("call", [migrate, check], ids=["migrate", "check"])
async def test_old_server_is_refused_before_any_statement(scratch_url, monkeypatch, call):
    await _create_old_schema(scratch_url)
    before = await database_picture(scratch_url)
    # As if the server were older than the minimum.
    monkeypatch.setattr(runner, "MIN_SERVER_VERSION", (999,))
    statements = []

    def record(conn, cursor, statement, *args):
        statements.append(statement)

    event.listen(Engine, "before_cursor_execute", record)
    try:
        with pytest.raises(UnsupportedServer, match="is not supported") as raised:
            await asyncio.wait_for(asyncio.to_thread(call, _dsn(scratch_url)), TIMEOUT)
    finally:
        event.remove(Engine, "before_cursor_execute", record)

    assert raised.value.exit_code == 1
    assert statements == []
    assert await database_picture(scratch_url) == before


# --- machines is locked last, and deadlocks are retried ---------------------

INSERT_POOL_CONFIG = (
    "INSERT INTO pool_config VALUES (1, 1, 1, 1, 'x', 'y', 1, 'theirs', true, now())"
)


@pytest.mark.parametrize("commit", [True, False], ids=["blocker-commits", "blocker-rolls-back"])
async def test_waiting_on_the_pool_config_seed_does_not_block_machines(scratch_url, commit):
    await _alembic(scratch_url, command.upgrade, BASELINE)

    async with connect(scratch_url) as blocker:
        await blocker.execute(text(INSERT_POOL_CONFIG))
        async with _runner_thread(scratch_url, lock_timeout="10s", attempts=1) as run:
            try:
                await _wait_until_lock_wait(scratch_url, "a.query LIKE '%INSERT INTO pool_config%'")
                async with connect(scratch_url) as reader:
                    await reader.execute(text("SET LOCAL statement_timeout = '2s'"))
                    await reader.execute(text("SELECT * FROM machines"))
                assert not run.done()
                if commit:
                    await blocker.commit()
            finally:
                await blocker.rollback()

    assert run.result() == MigrationResult(action="upgraded", attempts=1)
    assert await revisions(scratch_url) == [HEAD]
    (row,) = await fetch(scratch_url, "SELECT browser_image FROM pool_config")
    assert row["browser_image"] == ("theirs" if commit else "")


async def test_deadlock_is_rolled_back_and_retried(
    scratch_url, first_failed_attempt, caplog
):
    await _alembic(scratch_url, command.upgrade, BASELINE)
    # The side that checks for the deadlock first is cancelled: the runner.
    # Its check comes this long after it starts waiting, which is also how
    # long the test has to close the cycle.
    await execute_script(
        scratch_url, f"ALTER DATABASE {scratch_url.database} SET deadlock_timeout = '3s'"
    )

    async with connect(scratch_url) as other:
        await other.execute(text("SET deadlock_timeout = '20s'"))
        await other.execute(text("SELECT 1 FROM machines LIMIT 1"))
        async with _runner_thread(
            scratch_url, lock_timeout="8s", attempts=3, retry_delay=0.1
        ) as run:
            try:
                await _wait_until_lock_wait(scratch_url, "l.relation = 'machines'::regclass")
                # Waits for the runner's uncommitted seed: a cycle.
                await asyncio.wait_for(other.execute(text(INSERT_POOL_CONFIG)), 15)
                await other.commit()
            finally:
                await other.rollback()

    assert run.result() == MigrationResult(action="upgraded", attempts=2)
    assert first_failed_attempt.errors[0].orig.sqlstate == "40P01"
    assert "deadlock detected (attempt 1 of 3)" in caplog.text
    assert await revisions(scratch_url) == [HEAD]
    assert await fetch(scratch_url, "SELECT browser_image FROM pool_config") == [
        {"browser_image": "theirs"}
    ]


# --- One runner at a time, and nothing changes under it ---------------------

# id: (database before the run, change made after the first inspection)
RACES = {
    "column-dropped": ("old", "ALTER TABLE machines DROP COLUMN hot_since"),
    "default-added": ("old", "ALTER TABLE machines ALTER COLUMN total_hot_seconds SET DEFAULT 0"),
    "stamped-by-someone": (
        "old",
        f"{EMPTY_VERSION_TABLE}; INSERT INTO alembic_version VALUES ('0001')",
    ),
    "table-appears-in-empty-database": ("empty", "CREATE TABLE machines (id text)"),
    "revision-changes": ("baseline", "UPDATE alembic_version SET version_num = '0002'"),
}


@pytest.mark.parametrize("start, change", RACES.values(), ids=RACES.keys())
async def test_change_after_inspection_aborts_with_nothing_written(
    scratch_url, monkeypatch, start, change
):
    if start == "old":
        await _create_old_schema(scratch_url)
    elif start == "baseline":
        await _alembic(scratch_url, command.upgrade, BASELINE)

    inspect_database = runner._inspect
    after_change = []

    async def inspect_then_change(*args):
        state = await inspect_database(*args)
        await execute_script(scratch_url, change)
        after_change.append(await database_picture(scratch_url))
        return state

    monkeypatch.setattr(runner, "_inspect", inspect_then_change)

    with pytest.raises(StateChanged) as raised:
        await _migrate(scratch_url)

    assert raised.value.exit_code == 6
    assert len(after_change) == 1, "a changed database must not be retried"
    assert await database_picture(scratch_url) == after_change[0]


async def test_runner_waits_for_the_migration_advisory_lock(scratch_url, first_failed_attempt):
    await _create_old_schema(scratch_url)
    before = await database_picture(scratch_url)

    async def nothing_changed():
        assert await database_picture(scratch_url) == before

    result = await _migrate_while_locked_then_release(
        scratch_url,
        first_failed_attempt,
        nothing_changed,
        f"SELECT pg_advisory_xact_lock({MIGRATION_LOCK_KEY})",
    )

    assert "pg_advisory_xact_lock" in str(first_failed_attempt.errors[0])
    assert result.action == "adopted"
    assert result.attempts >= 2
    assert await revisions(scratch_url) == [HEAD]


async def test_two_runners_at_once_adopt_only_once(scratch_url):
    """Two processes, as two releases would be (Alembic cannot run twice in one)."""
    await _create_old_schema(scratch_url)
    before = await table_rows(scratch_url)

    # Holding the migration lock until both wait on it means both made their
    # first inspection while the database was still unversioned.
    async with _holding(
        scratch_url, f"SELECT pg_advisory_xact_lock({MIGRATION_LOCK_KEY})"
    ) as release:
        runs = [
            asyncio.create_task(_cli(scratch_url, "--lock-timeout", "20s", "--attempts", "1"))
            for _ in range(2)
        ]
        try:
            await _wait_until_lock_wait(scratch_url, "l.locktype = 'advisory'", backends=2)
        finally:
            await release()
            await asyncio.wait(runs, timeout=TIMEOUT)

    outputs = [run.result().stdout + run.result().stderr for run in runs]
    assert sorted(run.result().returncode for run in runs) == [0, 6], outputs
    assert sum("done: adopted" in output for output in outputs) == 1, outputs
    assert await revisions(scratch_url) == [HEAD]
    _assert_old_rows_intact(before, await table_rows(scratch_url))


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


@pytest.mark.parametrize("start", [BASELINE, HEAD])
async def test_downgrade_below_the_baseline_is_refused(scratch_url, start):
    await _alembic(scratch_url, command.upgrade, start)
    before = await database_picture(scratch_url)

    with pytest.raises(RuntimeError, match="refusing to downgrade below the baseline"):
        await _alembic(scratch_url, command.downgrade, "base")

    assert await database_picture(scratch_url) == before
    assert set(runner.baseline_metadata(_script(scratch_url)).tables) <= await table_names(
        scratch_url
    )


def _script(url: URL) -> ScriptDirectory:
    return ScriptDirectory.from_config(alembic_config(_dsn(url)))
