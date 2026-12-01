"""``python -m app.db.migrate --check``: report what a real run would do.

Check mode is meant to be pointed at production, so besides the answers these
tests pin that it cannot change anything.
"""

import asyncio

import pytest
from alembic import command
from sqlalchemy import text
from sqlalchemy.engine import URL
from sqlalchemy.exc import DBAPIError

import app.db.migrate as runner
from app.db.migrate import (
    MIGRATION_LOCK_KEY,
    LockTimeout,
    SchemaDrift,
    UnknownRevision,
    check,
)
from tests.pg.scratch import database_picture, execute_script, revisions, table_names, table_rows
from tests.pg.test_migrate import (
    BASELINE,
    EMPTY_VERSION_TABLE,
    HEAD,
    TIMEOUT,
    _alembic,
    _assert_old_rows_intact,
    _cli,
    _create_old_schema,
    _dsn,
    _holding,
    _migrate,
    scratch_url,  # noqa: F401  (fixture)
)

HAND_ADDED_DEFAULT = "ALTER TABLE machines ALTER COLUMN total_hot_seconds SET DEFAULT 0"
DROP_HAND_ADDED_DEFAULT = "ALTER TABLE machines ALTER COLUMN total_hot_seconds DROP DEFAULT"


# --- Starting states ---------------------------------------------------------


async def _empty(url: URL) -> None:
    pass


async def _unversioned(url: URL) -> None:
    await _create_old_schema(url)


async def _empty_version_table(url: URL) -> None:
    await _create_old_schema(url)
    await execute_script(url, EMPTY_VERSION_TABLE)


async def _at_baseline(url: URL) -> None:
    await _alembic(url, command.upgrade, BASELINE)


async def _at_head(url: URL) -> None:
    await _alembic(url, command.upgrade, HEAD)


async def _hand_added_default(url: URL) -> None:
    await _create_old_schema(url)
    await execute_script(url, HAND_ADDED_DEFAULT)


async def _dropped_column(url: URL) -> None:
    await _create_old_schema(url)
    await execute_script(url, "ALTER TABLE machines DROP COLUMN hot_since")


async def _unknown_revision(url: URL) -> None:
    await _create_old_schema(url)
    await execute_script(
        url, f"{EMPTY_VERSION_TABLE}; INSERT INTO alembic_version VALUES ('feedface')"
    )


# id: (starting state, action a run would report, text the check must print)
PROCEEDING = {
    "empty-database": (_empty, "created", "create the schema from empty, up to 0002"),
    "no-version-table": (_unversioned, "adopted", "stamp it and upgrade to 0002"),
    "empty-version-table": (_empty_version_table, "adopted", "stamp it and upgrade to 0002"),
    "at-baseline": (_at_baseline, "upgraded", "at revision 0001: upgrade it to 0002"),
    "at-head": (_at_head, "current", "at the newest revision, 0002: nothing to do"),
}

# id: (starting state, error, exit code, text the check must print)
STOPPING = {
    "hand-added-default": (
        _hand_added_default,
        SchemaDrift,
        3,
        "  - column machines.total_hot_seconds is INTEGER NOT NULL DEFAULT 0, "
        "expected INTEGER NOT NULL",
    ),
    "dropped-column": (
        _dropped_column,
        SchemaDrift,
        3,
        "  - missing column machines.hot_since",
    ),
    "unknown-revision": (_unknown_revision, UnknownRevision, 4, "feedface"),
}


async def _check(url: URL, **kwargs) -> runner.Plan:
    return await asyncio.wait_for(asyncio.to_thread(check, _dsn(url), **kwargs), TIMEOUT)


def _assert_last_line(output: str, message: str) -> None:
    last = output.strip().splitlines()[-1]
    assert last.endswith(f"app.db.migrate: {message}"), output


# --- 1. Each classification, through the CLI ---------------------------------


@pytest.mark.parametrize("prepare, action, said", PROCEEDING.values(), ids=PROCEEDING.keys())
async def test_check_reports_what_a_run_would_do_and_changes_nothing(
    scratch_url, prepare, action, said
):
    await prepare(scratch_url)
    before = await database_picture(scratch_url)

    completed = await _cli(scratch_url, "--check")

    output = completed.stdout + completed.stderr
    assert completed.returncode == 0, output
    assert "read-only: nothing will be changed" in output
    assert said in output
    _assert_last_line(output, f"check: {action}")
    assert await database_picture(scratch_url) == before


@pytest.mark.parametrize(
    "prepare, error, exit_code, said", STOPPING.values(), ids=STOPPING.keys()
)
async def test_check_says_a_run_would_stop_and_changes_nothing(
    scratch_url, prepare, error, exit_code, said
):
    await prepare(scratch_url)
    before = await database_picture(scratch_url)

    completed = await _cli(scratch_url, "--check")

    output = completed.stdout + completed.stderr
    assert completed.returncode == exit_code, output
    assert said in output
    _assert_last_line(output, f"check: a real run would stop here (exit {exit_code})")
    assert await database_picture(scratch_url) == before


async def test_check_that_cannot_read_in_time_exits_5(scratch_url):
    await _at_baseline(scratch_url)

    async with _holding(scratch_url, "LOCK TABLE alembic_version IN ACCESS EXCLUSIVE MODE"):
        completed = await _cli(
            scratch_url,
            "--check",
            "--lock-timeout", "300ms",
            "--attempts", "3",
            "--retry-delay", "0.05",
        )

    output = completed.stdout + completed.stderr
    assert completed.returncode == LockTimeout.exit_code == 5, output
    assert "attempt 1 of 3" in output
    assert "attempt 2 of 3" in output
    assert "any of 3 attempts" in output
    _assert_last_line(output, "check: a real run would stop here (exit 5)")


async def test_check_retries_a_blocked_read_and_then_succeeds(scratch_url, monkeypatch):
    await _at_baseline(scratch_url)
    inspect_database = runner._inspect
    loop = asyncio.get_running_loop()
    first_failure = asyncio.Event()
    reads = []

    async def reporting(*args, **kwargs):
        reads.append(None)
        try:
            return await inspect_database(*args, **kwargs)
        except Exception:
            loop.call_soon_threadsafe(first_failure.set)
            raise

    monkeypatch.setattr(runner, "_inspect", reporting)

    async with _holding(
        scratch_url, "LOCK TABLE alembic_version IN ACCESS EXCLUSIVE MODE"
    ) as release:
        run = asyncio.create_task(
            asyncio.to_thread(
                check, _dsn(scratch_url), lock_timeout="300ms", attempts=20, retry_delay=0.05
            )
        )
        try:
            await asyncio.wait_for(first_failure.wait(), 10)
        finally:
            await release()
            await asyncio.wait({run}, timeout=TIMEOUT)

    assert run.result().action == "upgraded"
    assert len(reads) >= 2


# --- 2. The operator's workflow ----------------------------------------------


async def test_reconcile_a_hand_added_default_then_adopt(scratch_url):
    await _hand_added_default(scratch_url)
    rows = await table_rows(scratch_url)

    first = await _cli(scratch_url, "--check")
    assert first.returncode == 3, first.stdout + first.stderr

    await execute_script(scratch_url, DROP_HAND_ADDED_DEFAULT)
    second = await _cli(scratch_url, "--check")
    assert second.returncode == 0, second.stdout + second.stderr
    _assert_last_line(second.stdout + second.stderr, "check: adopted")
    assert await revisions(scratch_url) is None

    real = await _cli(scratch_url)
    assert real.returncode == 0, real.stdout + real.stderr
    _assert_last_line(real.stdout + real.stderr, "done: adopted (attempt 1)")
    assert await revisions(scratch_url) == [HEAD]
    _assert_old_rows_intact(rows, await table_rows(scratch_url))


# --- 3 and 4. Check mode cannot write ----------------------------------------


@pytest.mark.parametrize(
    "prepare, action",
    [(_empty, "created"), (_unversioned, "adopted"), (_at_baseline, "upgraded")],
    ids=["empty-database", "adoptable", "at-baseline"],
)
async def test_check_never_reaches_the_writing_path(scratch_url, monkeypatch, prepare, action):
    await prepare(scratch_url)
    before = await database_picture(scratch_url)

    def writing_path(*args, **kwargs):
        pytest.fail("check mode reached the writing path")

    monkeypatch.setattr(runner, "_upgrade", writing_path)
    monkeypatch.setattr(runner.command, "upgrade", writing_path)
    monkeypatch.setattr(runner.command, "stamp", writing_path)

    plan = await _check(scratch_url)

    assert plan.action == action
    assert await database_picture(scratch_url) == before


async def test_server_refuses_a_write_during_check(scratch_url, monkeypatch):
    await _unversioned(scratch_url)
    read_state = runner._read_state

    def write_then_read(conn, app_tables):
        conn.execute(text("CREATE TABLE check_must_not_write (id int)"))
        return read_state(conn, app_tables)

    monkeypatch.setattr(runner, "_read_state", write_then_read)

    with pytest.raises(DBAPIError) as raised:
        await _check(scratch_url)

    sqlstates = []
    cause = raised.value.orig
    while cause is not None:
        sqlstates.append(getattr(cause, "sqlstate", None))
        cause = cause.__cause__
    assert "25006" in sqlstates, raised.value  # read_only_sql_transaction
    assert "check_must_not_write" not in await table_names(scratch_url)


# --- 5. No migration lock ----------------------------------------------------


async def test_check_does_not_wait_for_the_migration_lock(scratch_url):
    await _unversioned(scratch_url)

    async with _holding(
        scratch_url, f"SELECT pg_advisory_xact_lock({MIGRATION_LOCK_KEY})"
    ) as release:
        # A lock timeout far beyond the bound: waiting for the lock would show.
        run = asyncio.create_task(
            asyncio.to_thread(check, _dsn(scratch_url), lock_timeout="30s")
        )
        try:
            done, _ = await asyncio.wait({run}, timeout=5)
            assert done, "check is waiting for the migration lock"
        finally:
            await release()
            await asyncio.wait({run}, timeout=TIMEOUT)

    assert run.result().action == "adopted"


# --- 6. check and migrate agree ----------------------------------------------


@pytest.mark.parametrize(
    "prepare", [state[0] for state in PROCEEDING.values()], ids=PROCEEDING.keys()
)
async def test_check_and_migrate_classify_alike(scratch_url, prepare):
    await prepare(scratch_url)

    plan = await _check(scratch_url)
    result = await _migrate(scratch_url)

    assert plan.action == result.action


@pytest.mark.parametrize(
    "prepare, error", [state[:2] for state in STOPPING.values()], ids=STOPPING.keys()
)
async def test_check_and_migrate_stop_alike(scratch_url, prepare, error):
    await prepare(scratch_url)

    with pytest.raises(error) as checked:
        await _check(scratch_url)
    with pytest.raises(error) as migrated:
        await _migrate(scratch_url)

    assert str(checked.value) == str(migrated.value)
