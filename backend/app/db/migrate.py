"""Migration runner: ``python -m app.db.migrate``.

Brings the database at DATABASE_URL to the newest Alembic revision. Fly runs
it as the release_command, in a temporary machine before a new version
starts; a non-zero exit stops the deploy and leaves the running version
untouched.

What it finds, and what it does:

* a recognised revision in alembic_version: upgrade to head;
* no application tables: upgrade to head from empty;
* application tables but no revision recorded (alembic_version absent or
  empty): compare them with the baseline revision. If they match, stamp the
  baseline and upgrade to head, in one transaction. If not, print the
  differences and exit non-zero without changing anything;
* a revision this code does not know: exit non-zero.

The database is inspected here, before Alembic runs, and not from inside
alembic/env.py, which starts its own event loop.

Every migration runs with a short lock timeout (alembic/env.py). When a lock
is not granted in time, the whole attempt is rolled back and retried after a
pause, a bounded number of times. Without the timeout an ALTER TABLE queued
behind a long-running transaction would block every query arriving after it.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import time
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import MetaData, inspect, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.db.models import Base
from app.db.url import normalize_database_url

logger = logging.getLogger("app.db.migrate")

BACKEND_DIR = Path(__file__).resolve().parents[2]
ALEMBIC_INI = BACKEND_DIR / "alembic.ini"
SCRIPT_LOCATION = BACKEND_DIR / "alembic"

BASELINE_REVISION = "0001"
VERSION_TABLE = "alembic_version"

# How long a migration statement may wait for a lock before the attempt is
# abandoned, how many attempts are made, and the pause before the next one
# (multiplied by the number of attempts made so far).
LOCK_TIMEOUT = "5s"
MAX_ATTEMPTS = 5
RETRY_DELAY = 2.0

# SQLSTATE lock_not_available, raised when lock_timeout expires.
_LOCK_NOT_AVAILABLE = "55P03"

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_SCHEMA_DRIFT = 3
EXIT_UNKNOWN_REVISION = 4
EXIT_LOCK_TIMEOUT = 5


class MigrationError(Exception):
    """The runner stopped. Its exit code says why."""

    exit_code = EXIT_FAILED


class SchemaDrift(MigrationError):
    """Unversioned tables that do not match the baseline. Nothing was changed."""

    exit_code = EXIT_SCHEMA_DRIFT


class UnknownRevision(MigrationError):
    """alembic_version names a revision this code does not have."""

    exit_code = EXIT_UNKNOWN_REVISION


class LockTimeout(MigrationError):
    """Locks were not granted within the timeout on any attempt."""

    exit_code = EXIT_LOCK_TIMEOUT


@dataclass(frozen=True)
class MigrationResult:
    """What a successful run did.

    ``action`` is "upgraded" (a revision was recorded), "created" (no
    application tables) or "adopted" (baseline stamped, then upgraded).
    ``attempts`` counts the lock-timeout retries plus the successful one.
    """

    action: str
    attempts: int


# --- Schema comparison -----------------------------------------------------
#
# A schema is reduced to a snapshot, one entry per table:
#   columns       {name: (type as Postgres DDL, nullable)}
#   primary_key   column names in key order
#   indexes       {name: (columns or expressions, unique, partial-index WHERE)}
#   foreign_keys  sorted (columns, referred table, referred columns)
# Column order, server defaults, sequences and constraint names other than
# index names are not compared.

_PG_DIALECT = postgresql.dialect()


def metadata_snapshot(metadata: MetaData) -> dict[str, dict]:
    """Snapshot of the tables a MetaData describes."""
    snapshot: dict[str, dict] = {}
    for table in metadata.sorted_tables:
        snapshot[table.name] = {
            "columns": {
                column.name: (column.type.compile(dialect=_PG_DIALECT), bool(column.nullable))
                for column in table.columns
            },
            "primary_key": tuple(column.name for column in table.primary_key.columns),
            "indexes": {
                index.name: (
                    tuple(column.name for column in index.columns),
                    bool(index.unique),
                    None,
                )
                for index in table.indexes
            },
            "foreign_keys": sorted(
                (
                    tuple(element.parent.name for element in fk.elements),
                    fk.referred_table.name,
                    tuple(element.column.name for element in fk.elements),
                )
                for fk in table.foreign_key_constraints
            ),
        }
    return snapshot


def database_snapshot(conn: Connection, tables: Iterable[str]) -> dict[str, dict]:
    """Snapshot of those of ``tables`` that exist in the connected database."""
    inspector = inspect(conn)
    present = set(inspector.get_table_names())
    snapshot: dict[str, dict] = {}
    for name in sorted(present.intersection(tables)):
        snapshot[name] = {
            "columns": {
                column["name"]: (column["type"].compile(dialect=conn.dialect), bool(column["nullable"]))
                for column in inspector.get_columns(name)
            },
            "primary_key": tuple(inspector.get_pk_constraint(name)["constrained_columns"]),
            "indexes": {
                index["name"]: (
                    tuple(index.get("expressions") or index["column_names"]),
                    bool(index["unique"]),
                    index.get("dialect_options", {}).get("postgresql_where"),
                )
                for index in inspector.get_indexes(name)
            },
            "foreign_keys": sorted(
                (
                    tuple(fk["constrained_columns"]),
                    fk["referred_table"],
                    tuple(fk["referred_columns"]),
                )
                for fk in inspector.get_foreign_keys(name)
            ),
        }
    return snapshot


def _describe_column(shape: tuple[str, bool]) -> str:
    type_, nullable = shape
    return f"{type_} {'NULL' if nullable else 'NOT NULL'}"


def _describe_index(shape: tuple) -> str:
    columns, unique, where = shape
    text_ = f"{'UNIQUE ' if unique else ''}({', '.join(str(c) for c in columns)})"
    return f"{text_} WHERE {where}" if where else text_


def diff_snapshots(expected: dict[str, dict], actual: dict[str, dict]) -> list[str]:
    """Human-readable differences between two snapshots; empty when equal."""
    lines: list[str] = []
    for table in sorted(expected.keys() - actual.keys()):
        lines.append(f"missing table {table}")
    for table in sorted(actual.keys() - expected.keys()):
        lines.append(f"unexpected table {table}")

    for table in sorted(expected.keys() & actual.keys()):
        want, have = expected[table], actual[table]

        want_cols, have_cols = want["columns"], have["columns"]
        for column in sorted(want_cols.keys() - have_cols.keys()):
            lines.append(f"missing column {table}.{column} ({_describe_column(want_cols[column])})")
        for column in sorted(have_cols.keys() - want_cols.keys()):
            lines.append(f"unexpected column {table}.{column} ({_describe_column(have_cols[column])})")
        for column in sorted(want_cols.keys() & have_cols.keys()):
            if want_cols[column] != have_cols[column]:
                lines.append(
                    f"column {table}.{column} is {_describe_column(have_cols[column])}, "
                    f"expected {_describe_column(want_cols[column])}"
                )

        if want["primary_key"] != have["primary_key"]:
            lines.append(
                f"primary key of {table} is {have['primary_key']}, expected {want['primary_key']}"
            )

        want_idx, have_idx = want["indexes"], have["indexes"]
        for index in sorted(want_idx.keys() - have_idx.keys()):
            lines.append(f"missing index {index} on {table} {_describe_index(want_idx[index])}")
        for index in sorted(have_idx.keys() - want_idx.keys()):
            lines.append(f"unexpected index {index} on {table} {_describe_index(have_idx[index])}")
        for index in sorted(want_idx.keys() & have_idx.keys()):
            if want_idx[index] != have_idx[index]:
                lines.append(
                    f"index {index} on {table} is {_describe_index(have_idx[index])}, "
                    f"expected {_describe_index(want_idx[index])}"
                )

        for fk in want["foreign_keys"]:
            if fk not in have["foreign_keys"]:
                lines.append(f"missing foreign key on {table}: {fk}")
        for fk in have["foreign_keys"]:
            if fk not in want["foreign_keys"]:
                lines.append(f"unexpected foreign key on {table}: {fk}")
    return lines


# --- Inspection ------------------------------------------------------------


@dataclass(frozen=True)
class DatabaseState:
    # Rows of alembic_version; None when the table does not exist.
    revisions: tuple[str, ...] | None
    # Snapshot of the application tables that exist.
    schema: dict[str, dict]


def _read_state(conn: Connection, app_tables: set[str]) -> DatabaseState:
    tables = set(inspect(conn).get_table_names())
    revisions = None
    if VERSION_TABLE in tables:
        rows = conn.execute(text(f"SELECT version_num FROM {VERSION_TABLE}"))
        revisions = tuple(row[0] for row in rows)
    return DatabaseState(revisions=revisions, schema=database_snapshot(conn, app_tables))


async def _inspect(database_url: str, lock_timeout: str, app_tables: set[str]) -> DatabaseState:
    url, connect_args = normalize_database_url(database_url)
    engine = create_async_engine(url, poolclass=NullPool, connect_args=connect_args)
    try:
        async with engine.connect() as conn:
            await conn.execute(
                text("SELECT set_config('lock_timeout', :timeout, false)"),
                {"timeout": lock_timeout},
            )
            return await conn.run_sync(_read_state, app_tables)
    finally:
        await engine.dispose()


# --- Running ---------------------------------------------------------------


def alembic_config(database_url: str, lock_timeout: str = LOCK_TIMEOUT) -> Config:
    """Alembic configuration for this backend, independent of the working directory."""
    config = Config(str(ALEMBIC_INI))
    config.set_main_option("script_location", str(SCRIPT_LOCATION))
    # Through attributes, not the ini: a password may contain '%'.
    config.attributes["database_url"] = database_url
    config.attributes["lock_timeout"] = lock_timeout
    config.attributes["configure_logger"] = False
    return config


def baseline_metadata(script: ScriptDirectory) -> MetaData:
    """The baseline schema, as defined by the baseline revision itself."""
    return script.get_revision(BASELINE_REVISION).module.baseline_metadata()


def _migrate_once(config: Config, script: ScriptDirectory, database_url: str, lock_timeout: str) -> str:
    baseline = baseline_metadata(script)
    app_tables = set(baseline.tables) | set(Base.metadata.tables)
    state = asyncio.run(_inspect(database_url, lock_timeout, app_tables))

    if state.revisions:
        known = {rev.revision for rev in script.walk_revisions()}
        unknown = [rev for rev in state.revisions if rev not in known]
        if unknown:
            raise UnknownRevision(
                f"{VERSION_TABLE} records revision(s) {', '.join(unknown)}, which this "
                f"release does not have (newest known: {', '.join(script.get_heads())}). "
                "Is the database ahead of this code? Nothing was changed."
            )
        logger.info("database is at revision %s; upgrading to head", ", ".join(state.revisions))
        command.upgrade(config, "head")
        return "upgraded"

    if not state.schema:
        logger.info("no application tables; creating the schema from empty")
        command.upgrade(config, "head")
        return "created"

    differences = diff_snapshots(metadata_snapshot(baseline), state.schema)
    if differences:
        raise SchemaDrift(
            f"the database has application tables but no recorded revision, and they "
            f"differ from baseline revision {BASELINE_REVISION}. Nothing was changed.\n"
            + "\n".join(f"  - {line}" for line in differences)
        )
    logger.info(
        "unversioned tables match baseline revision %s; stamping it and upgrading to head "
        "in one transaction",
        BASELINE_REVISION,
    )
    # alembic/env.py stamps inside the upgrade's transaction, so if the
    # upgrade fails the database is left unversioned, exactly as found.
    config.attributes["stamp_before_upgrade"] = BASELINE_REVISION
    try:
        command.upgrade(config, "head")
    finally:
        del config.attributes["stamp_before_upgrade"]
    return "adopted"


def _is_lock_timeout(exc: DBAPIError) -> bool:
    error = exc.orig
    while error is not None:
        if getattr(error, "sqlstate", None) == _LOCK_NOT_AVAILABLE:
            return True
        error = error.__cause__
    return False


def migrate(
    database_url: str,
    *,
    lock_timeout: str = LOCK_TIMEOUT,
    attempts: int = MAX_ATTEMPTS,
    retry_delay: float = RETRY_DELAY,
) -> MigrationResult:
    """Bring the database to head. Raises MigrationError when it cannot.

    Synchronous: it starts event loops of its own, so call it from a thread
    when an event loop is already running.
    """
    config = alembic_config(database_url, lock_timeout)
    script = ScriptDirectory.from_config(config)

    for attempt in range(1, attempts + 1):
        try:
            action = _migrate_once(config, script, database_url, lock_timeout)
            return MigrationResult(action=action, attempts=attempt)
        except DBAPIError as exc:
            if not _is_lock_timeout(exc):
                raise
            if attempt == attempts:
                raise LockTimeout(
                    f"a lock was not granted within {lock_timeout} on any of {attempts} "
                    "attempts; another transaction is holding a table the migration "
                    "needs. The last attempt was rolled back."
                ) from exc
            delay = retry_delay * attempt
            logger.warning(
                "lock not granted within %s (attempt %d of %d); the attempt was rolled "
                "back, retrying in %.1fs",
                lock_timeout,
                attempt,
                attempts,
                delay,
            )
            time.sleep(delay)

    raise MigrationError("attempts must be at least 1")


def _redacted(database_url: str) -> str:
    try:
        return make_url(database_url).render_as_string(hide_password=True)
    except Exception:
        return "<unparseable DATABASE_URL>"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m app.db.migrate",
        description="Bring the database at DATABASE_URL to the newest migration.",
    )
    parser.add_argument(
        "--lock-timeout",
        default=LOCK_TIMEOUT,
        help=f"Postgres lock_timeout for each attempt (default {LOCK_TIMEOUT})",
    )
    parser.add_argument(
        "--attempts",
        type=int,
        default=MAX_ATTEMPTS,
        help=f"attempts before giving up on locks (default {MAX_ATTEMPTS})",
    )
    parser.add_argument(
        "--retry-delay",
        type=float,
        default=RETRY_DELAY,
        help=f"seconds before the next attempt, times the attempts so far (default {RETRY_DELAY})",
    )
    args = parser.parse_args(argv)
    if args.attempts < 1:
        parser.error("--attempts must be at least 1")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    database_url = settings.database_url
    logger.info("migrating %s", _redacted(database_url))
    try:
        result = migrate(
            database_url,
            lock_timeout=args.lock_timeout,
            attempts=args.attempts,
            retry_delay=args.retry_delay,
        )
    except MigrationError as exc:
        logger.error("%s", exc)
        return exc.exit_code
    except Exception:
        logger.exception("migration failed")
        return EXIT_FAILED

    logger.info("done: %s (attempt %d)", result.action, result.attempts)
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
