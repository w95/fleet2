"""Migration runner: ``python -m app.db.migrate``.

Brings the database at DATABASE_URL to the newest Alembic revision. Fly runs
it as the release_command, in a temporary machine before a new version
starts; a non-zero exit stops the deploy and leaves the running version
untouched.

What it finds, and what it does:

* the newest revision in alembic_version: nothing;
* an older recognised revision: upgrade to head;
* no application tables: upgrade to head from empty;
* application tables but no revision recorded (alembic_version absent or
  empty): compare them with the baseline revision. If they match, stamp the
  baseline and upgrade to head, in one transaction. If not, print the
  differences and exit non-zero without changing anything;
* a revision this code does not know: exit non-zero.

The database is inspected here first, before Alembic runs and not from
inside alembic/env.py, which starts its own event loop; drift and unknown
revisions stop the run there. The migration transaction then takes an
advisory lock, so only one runner migrates at a time, and reads the state
again on its own connection. If anything changed since the first look, it
stops with nothing changed.

``--check`` only inspects and reports what a real run would do, in a
read-only transaction: no Alembic command, no advisory lock, no writes.

Every migration transaction runs with a short lock timeout (alembic/env.py).
When a lock is not granted in time, or Postgres breaks a deadlock by
cancelling the migration, the whole attempt is rolled back and retried after
a pause, a bounded number of times. Without the timeout an ALTER TABLE queued
behind a long-running transaction would block every query arriving after it.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import re
import sys
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any, TypeVar
from pathlib import Path

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import Column, MetaData, inspect, text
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

# Key of the transaction-level advisory lock every migration transaction
# takes first (alembic/env.py), so that two runners never migrate at once.
MIGRATION_LOCK_KEY = 7_036_574_116_301_660_211

# SQLSTATEs after which an attempt is rolled back and retried.
_RETRYABLE = {
    "55P03": "lock not granted within the lock timeout",  # lock_not_available
    "40P01": "deadlock detected",  # deadlock_detected
}

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_SCHEMA_DRIFT = 3
EXIT_UNKNOWN_REVISION = 4
EXIT_LOCK_TIMEOUT = 5
EXIT_STATE_CHANGED = 6
EXIT_POSTCONDITION = 7

# The catalog queries need Postgres 12 (pg_attribute.attgenerated).
MIN_SERVER_VERSION = (12,)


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
    """Every attempt hit a lock timeout or a deadlock. Nothing was changed."""

    exit_code = EXIT_LOCK_TIMEOUT


class StateChanged(MigrationError):
    """The database changed between inspection and migration. Nothing was changed."""

    exit_code = EXIT_STATE_CHANGED


class PostconditionFailed(MigrationError):
    """After migrating, the database was not at head with every model table
    and column in place. The migration transaction was rolled back."""

    exit_code = EXIT_POSTCONDITION


class UnsupportedServer(MigrationError):
    """The Postgres server is older than MIN_SERVER_VERSION. Nothing was changed."""

    exit_code = EXIT_FAILED


T = TypeVar("T")

# A Postgres duration: a number with an optional unit (milliseconds without).
_DURATION = re.compile(r"^\s*(\d+(?:\.\d*)?|\.\d+)\s*(us|ms|s|min|h|d)?\s*$")
_MS_PER_UNIT = {None: 1.0, "us": 0.001, "ms": 1.0, "s": 1e3, "min": 6e4, "h": 3.6e6, "d": 8.64e7}


def validate_lock_timeout(value: str) -> str:
    """Return ``value`` if it is a lock timeout of at least 1ms.

    Raises ValueError otherwise. A timeout of 0 (or one Postgres would round
    to 0) disables the bound altogether, which the runner must never do.
    """
    match = _DURATION.match(value)
    if not match:
        raise ValueError(f"lock timeout {value!r} is not a Postgres duration such as 5s or 500ms")
    if float(match[1]) * _MS_PER_UNIT[match[2]] < 1:
        raise ValueError(
            f"lock timeout {value!r} is below 1ms; Postgres treats 0 as no timeout at all"
        )
    return value.strip()


@dataclass(frozen=True)
class MigrationResult:
    """What a successful run did.

    ``action`` is "current" (already at head, nothing done), "upgraded" (an
    older revision was recorded), "created" (no application tables) or
    "adopted" (baseline stamped, then upgraded). ``attempts`` counts the
    retried attempts plus the successful one.
    """

    action: str
    attempts: int


# --- Schema comparison -----------------------------------------------------
#
# A schema is reduced to a snapshot, one entry per table:
#   columns       {name: {"type": Postgres DDL type, "nullable": bool,
#                         "default": None | AUTOINCREMENT | expression}}
#   primary_key   column names in key order
#   indexes       {name: {"columns", "unique", "method", "plain", "valid",
#                         "predicate"}}, primary key index excluded. "plain"
#                 means no expressions and default ordering, operator class
#                 and collation on every key column.
#   foreign_keys  sorted (columns, referred table, referred columns, options)
#   extras        sorted descriptions of anything else attached to the table:
#                 other constraints (unique, check, exclusion, constraint
#                 triggers), user triggers, rules, row-level security and
#                 policies, a non-plain table kind or persistence
# Column order and constraint names other than index names are not compared.

# A column whose values come from a sequence owned by the column (SERIAL) or
# from an identity. Either is accepted for the baseline's integer keys.
AUTOINCREMENT = "autoincrement"

_PG_DIALECT = postgresql.dialect()

_FK_ACTIONS = {"a": "NO ACTION", "r": "RESTRICT", "c": "CASCADE", "n": "SET NULL", "d": "SET DEFAULT"}
_FK_MATCH = {"s": "SIMPLE", "f": "FULL", "p": "PARTIAL"}


def _fk_options(
    on_delete: str | None,
    on_update: str | None,
    match: str | None,
    deferrable: bool,
    initially_deferred: bool,
    valid: bool,
) -> str:
    options = (
        f"ON DELETE {(on_delete or 'NO ACTION').upper()} "
        f"ON UPDATE {(on_update or 'NO ACTION').upper()} "
        f"MATCH {(match or 'SIMPLE').upper()}"
    )
    if deferrable:
        options += " DEFERRABLE INITIALLY " + ("DEFERRED" if initially_deferred else "IMMEDIATE")
    else:
        options += " NOT DEFERRABLE"
    if not valid:
        options += " NOT VALID"
    return options


def _expected_default(column: Column) -> str | None:
    if column.table.autoincrement_column is column:
        return AUTOINCREMENT
    if column.server_default is not None:
        arg = getattr(column.server_default, "arg", None)
        return getattr(arg, "text", str(arg))
    return None


def metadata_snapshot(metadata: MetaData) -> dict[str, dict]:
    """Snapshot of the tables a MetaData describes, as create_all would build them."""
    snapshot: dict[str, dict] = {}
    for table in metadata.sorted_tables:
        snapshot[table.name] = {
            "columns": {
                column.name: {
                    "type": column.type.compile(dialect=_PG_DIALECT),
                    "nullable": bool(column.nullable),
                    "default": _expected_default(column),
                }
                for column in table.columns
            },
            "primary_key": tuple(column.name for column in table.primary_key.columns),
            "indexes": {
                index.name: {
                    "columns": tuple(column.name for column in index.columns),
                    "unique": bool(index.unique),
                    "method": index.dialect_kwargs.get("postgresql_using") or "btree",
                    "plain": True,
                    "valid": True,
                    "predicate": None,
                }
                for index in table.indexes
            },
            "foreign_keys": sorted(
                (
                    tuple(element.parent.name for element in fk.elements),
                    fk.referred_table.name,
                    tuple(element.column.name for element in fk.elements),
                    _fk_options(
                        fk.ondelete,
                        fk.onupdate,
                        fk.match,
                        bool(fk.deferrable),
                        (fk.initially or "").upper() == "DEFERRED",
                        True,
                    ),
                )
                for fk in table.foreign_key_constraints
            ),
            "extras": [],
        }
    return snapshot


# Each application table is resolved the way Postgres resolves the app's
# unqualified names: by search-path visibility. Everything after works on the
# resolved relation's OID (or its explicitly named schema), never on
# current_schema(), which is only the first schema of the search path.
_RESOLVE_SQL = text(
    """
    SELECT t.name, c.oid, n.nspname AS schema,
           c.relkind::text AS relkind, c.relpersistence::text AS relpersistence,
           c.relrowsecurity, c.relforcerowsecurity
    FROM unnest(CAST(:names AS text[])) AS t(name)
    JOIN pg_class c ON c.oid = to_regclass(quote_ident(t.name))
    JOIN pg_namespace n ON n.oid = c.relnamespace
    """
)

_COLUMN_DEFAULTS_SQL = text(
    """
    SELECT a.attname AS name,
           a.attidentity::text AS identity,
           a.attgenerated::text AS generated,
           pg_get_expr(d.adbin, d.adrelid) AS default_expr,
           coalesce(
               pg_get_expr(d.adbin, d.adrelid) = format(
                   'nextval(%L::regclass)',
                   pg_get_serial_sequence(a.attrelid::regclass::text, a.attname)::regclass::text
               ),
               false
           ) AS owned_serial
    FROM pg_attribute a
    LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
    WHERE a.attrelid = :oid AND a.attnum > 0 AND NOT a.attisdropped
    """
)

_INDEXES_SQL = text(
    """
    SELECT ic.relname AS name,
           am.amname AS method,
           i.indisunique AS unique,
           (i.indisvalid AND i.indisready AND i.indislive) AS valid,
           pg_get_expr(i.indpred, i.indrelid) AS predicate,
           (i.indexprs IS NULL
            AND NOT EXISTS (
                SELECT 1 FROM unnest(i.indoption::int2[]) AS o(option) WHERE o.option <> 0)
            AND NOT EXISTS (
                SELECT 1 FROM unnest(i.indclass::oid[]) AS k(opclass)
                JOIN pg_opclass opc ON opc.oid = k.opclass
                WHERE NOT opc.opcdefault)
            AND NOT EXISTS (
                SELECT 1 FROM unnest(i.indcollation::oid[], i.indkey::int2[]) AS k(coll, attnum)
                JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                WHERE k.coll <> a.attcollation)
           ) AS plain,
           ARRAY(
               SELECT coalesce(a.attname, '(expression)')
               FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
               LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
               ORDER BY k.ord
           ) AS columns
    FROM pg_index i
    JOIN pg_class ic ON ic.oid = i.indexrelid
    JOIN pg_am am ON am.oid = ic.relam
    WHERE i.indrelid = :oid AND NOT i.indisprimary
    """
)

_FOREIGN_KEYS_SQL = text(
    """
    SELECT ARRAY(
               SELECT a.attname FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
               JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum
               ORDER BY k.ord
           ) AS columns,
           con.confrelid AS referred_oid,
           format('%I.%I', refns.nspname, ref.relname) AS referred_qualified,
           ARRAY(
               SELECT a.attname FROM unnest(con.confkey) WITH ORDINALITY AS k(attnum, ord)
               JOIN pg_attribute a ON a.attrelid = con.confrelid AND a.attnum = k.attnum
               ORDER BY k.ord
           ) AS referred_columns,
           con.confdeltype::text AS on_delete,
           con.confupdtype::text AS on_update,
           con.confmatchtype::text AS match,
           con.condeferrable AS deferrable,
           con.condeferred AS deferred,
           con.convalidated AS valid
    FROM pg_constraint con
    JOIN pg_class ref ON ref.oid = con.confrelid
    JOIN pg_namespace refns ON refns.oid = ref.relnamespace
    WHERE con.conrelid = :oid AND con.contype = 'f'
    """
)

# 'n' rows are the NOT NULL constraints of Postgres 18+, already covered by
# the columns' nullability.
_EXTRAS_SQL = text(
    """
    SELECT 'constraint ' || conname || ': ' || pg_get_constraintdef(oid) AS extra
    FROM pg_constraint
    WHERE conrelid = :oid AND contype NOT IN ('p', 'f', 'n')
    UNION ALL
    SELECT 'deferrable primary key ' || conname
    FROM pg_constraint WHERE conrelid = :oid AND contype = 'p' AND condeferrable
    UNION ALL
    SELECT 'trigger ' || tgname || ': ' || pg_get_triggerdef(oid)
    FROM pg_trigger WHERE tgrelid = :oid AND NOT tgisinternal
    UNION ALL
    SELECT 'rule ' || rulename || ': ' || pg_get_ruledef(oid)
    FROM pg_rewrite WHERE ev_class = :oid AND rulename <> '_RETURN'
    UNION ALL
    SELECT 'policy ' || polname FROM pg_policy WHERE polrelid = :oid
    UNION ALL
    SELECT 'inheritance child ' || inhrelid::regclass::text
    FROM pg_inherits WHERE inhparent = :oid
    UNION ALL
    SELECT 'inherits from ' || inhparent::regclass::text
    FROM pg_inherits WHERE inhrelid = :oid
    """
)


def _column_default(row) -> str | None:
    if row.identity:
        return AUTOINCREMENT
    if row.generated:
        return f"GENERATED ALWAYS AS {row.default_expr}"
    if row.owned_serial:
        return AUTOINCREMENT
    return row.default_expr


def resolve_tables(conn: Connection, names: Iterable[str]) -> dict[str, Any]:
    """The relations the given unqualified names resolve to, as the app's
    queries would resolve them; names that resolve to nothing are left out."""
    rows = conn.execute(_RESOLVE_SQL, {"names": sorted(names)})
    return {row.name: row for row in rows}


def _table_snapshot(
    conn: Connection, inspector, name: str, table, app_names_by_oid: dict[int, str]
) -> dict:
    oid = table.oid

    defaults = {
        row.name: _column_default(row) for row in conn.execute(_COLUMN_DEFAULTS_SQL, {"oid": oid})
    }

    extras = [row.extra for row in conn.execute(_EXTRAS_SQL, {"oid": oid})]
    if table.relkind != "r":
        extras.append(f"relation kind {table.relkind!r} instead of an ordinary table")
    if table.relpersistence != "p":
        extras.append(f"persistence {table.relpersistence!r} instead of a permanent table")
    if table.relrowsecurity:
        extras.append("row-level security enabled")
    if table.relforcerowsecurity:
        extras.append("row-level security forced")

    return {
        "columns": {
            column["name"]: {
                "type": column["type"].compile(dialect=conn.dialect),
                "nullable": bool(column["nullable"]),
                "default": defaults.get(column["name"]),
            }
            for column in inspector.get_columns(name, schema=table.schema)
        },
        "primary_key": tuple(
            inspector.get_pk_constraint(name, schema=table.schema)["constrained_columns"]
        ),
        "indexes": {
            row.name: {
                "columns": tuple(row.columns),
                "unique": bool(row.unique),
                "method": row.method,
                "plain": bool(row.plain),
                "valid": bool(row.valid),
                "predicate": row.predicate,
            }
            for row in conn.execute(_INDEXES_SQL, {"oid": oid})
        },
        "foreign_keys": sorted(
            (
                tuple(row.columns),
                # The application table itself, by OID; anything else under
                # its qualified name, so that a same-named table elsewhere
                # does not pass for it.
                app_names_by_oid.get(row.referred_oid, row.referred_qualified),
                tuple(row.referred_columns),
                _fk_options(
                    _FK_ACTIONS.get(row.on_delete, row.on_delete),
                    _FK_ACTIONS.get(row.on_update, row.on_update),
                    _FK_MATCH.get(row.match, row.match),
                    row.deferrable,
                    row.deferred,
                    row.valid,
                ),
            )
            for row in conn.execute(_FOREIGN_KEYS_SQL, {"oid": oid})
        ),
        "extras": sorted(extras),
    }


def database_snapshot(conn: Connection, tables: Iterable[str]) -> dict[str, dict]:
    """Snapshot of those of ``tables`` that the search path resolves to."""
    resolved = resolve_tables(conn, tables)
    app_names_by_oid = {row.oid: name for name, row in resolved.items()}
    inspector = inspect(conn)
    return {
        name: _table_snapshot(conn, inspector, name, resolved[name], app_names_by_oid)
        for name in sorted(resolved)
    }


def _describe_column(shape: dict) -> str:
    text_ = f"{shape['type']} {'NULL' if shape['nullable'] else 'NOT NULL'}"
    if shape["default"] == AUTOINCREMENT:
        return f"{text_}, auto-increment (owned sequence or identity)"
    if shape["default"] is not None:
        return f"{text_} DEFAULT {shape['default']}"
    return text_


def _describe_index(shape: dict) -> str:
    text_ = (
        f"{'UNIQUE ' if shape['unique'] else ''}USING {shape['method']} "
        f"({', '.join(str(c) for c in shape['columns'])})"
    )
    if shape["predicate"]:
        text_ += f" WHERE {shape['predicate']}"
    if not shape["plain"]:
        text_ += " with expressions or non-default ordering, operator class or collation"
    if not shape["valid"]:
        text_ += " (INVALID)"
    return text_


def _describe_foreign_key(fk: tuple) -> str:
    columns, referred_table, referred_columns, options = fk
    return f"({', '.join(columns)}) REFERENCES {referred_table}({', '.join(referred_columns)}) {options}"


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
                lines.append(f"missing foreign key on {table}: {_describe_foreign_key(fk)}")
        for fk in have["foreign_keys"]:
            if fk not in want["foreign_keys"]:
                lines.append(f"unexpected foreign key on {table}: {_describe_foreign_key(fk)}")

        for extra in want["extras"]:
            if extra not in have["extras"]:
                lines.append(f"missing {extra} on {table}")
        for extra in have["extras"]:
            if extra not in want["extras"]:
                lines.append(f"unexpected {extra} on {table}")
    return lines


# --- Inspection ------------------------------------------------------------


@dataclass(frozen=True)
class DatabaseState:
    # Rows of alembic_version, sorted; None when the table does not exist.
    revisions: tuple[str, ...] | None
    # Snapshot of the application tables that exist.
    schema: dict[str, dict]


def _version_table_exists(conn: Connection) -> bool:
    # Resolved like Alembic's own unqualified name for it.
    return conn.execute(text(f"SELECT to_regclass('{VERSION_TABLE}') IS NOT NULL")).scalar_one()


def _read_revisions(conn: Connection) -> tuple[str, ...] | None:
    if not _version_table_exists(conn):
        return None
    rows = conn.execute(text(f"SELECT version_num FROM {VERSION_TABLE}"))
    return tuple(sorted(row[0] for row in rows))


def _read_state(conn: Connection, app_tables: set[str]) -> DatabaseState:
    return DatabaseState(revisions=_read_revisions(conn), schema=database_snapshot(conn, app_tables))


def _require_supported_server(version_info: tuple | None) -> None:
    if version_info is None or tuple(version_info[: len(MIN_SERVER_VERSION)]) < MIN_SERVER_VERSION:
        found = ".".join(str(part) for part in version_info or ()) or "unknown"
        raise UnsupportedServer(
            f"Postgres {found} is not supported: the runner needs Postgres "
            f"{'.'.join(map(str, MIN_SERVER_VERSION))} or newer. Nothing was changed."
        )


async def _inspect(
    database_url: str, lock_timeout: str, app_tables: set[str], *, read_only: bool = False
) -> DatabaseState:
    url, connect_args = normalize_database_url(database_url)
    engine = create_async_engine(url, poolclass=NullPool, connect_args=connect_args)
    try:
        async with engine.connect() as conn:
            # Known from connecting; no statement has run in the transaction yet.
            _require_supported_server(conn.dialect.server_version_info)
            if read_only:
                # The transaction's first statement: from here on the server
                # refuses any write in it. It is rolled back on exit anyway.
                await conn.execute(text("SET TRANSACTION READ ONLY"))
            # Transaction-local: the reads below run in this same transaction.
            await conn.execute(
                text("SELECT set_config('lock_timeout', :timeout, true)"),
                {"timeout": lock_timeout},
            )
            return await conn.run_sync(_read_state, app_tables)
    finally:
        await engine.dispose()


def _revalidator(expected: DatabaseState, app_tables: set[str]) -> Callable[[Connection], None]:
    """A check for alembic/env.py to run inside the migration transaction.

    It runs after the advisory lock is taken and before anything is written,
    on the connection that will migrate. It raises StateChanged, rolling the
    transaction back, unless the database is exactly as first inspected.
    """

    def revalidate(conn: Connection) -> None:
        current = _read_state(conn, app_tables)
        if current == expected:
            return
        changes: list[str] = []
        if current.revisions != expected.revisions:
            changes.append(
                f"{VERSION_TABLE} was {_describe_revisions(expected.revisions)}, "
                f"is now {_describe_revisions(current.revisions)}"
            )
        changes.extend(diff_snapshots(expected.schema, current.schema))
        if not changes:
            changes.append("index definitions changed")
        raise StateChanged(
            "the database changed between the first inspection and the migration "
            "(another runner, or someone altering the schema?). Nothing was changed.\n"
            + "\n".join(f"  - {line}" for line in changes)
        )

    return revalidate


def _before_migrations(expected: DatabaseState, app_tables: set[str]) -> Callable[[Connection], None]:
    """What alembic/env.py runs after the advisory lock, before any migration.

    Re-validates the state, then takes the locks the version update at the
    end of the transaction will need, on the table and its row. Any wait for
    them, and any lock timeout, then happens before machines is altered, so
    nothing queues behind the exclusive lock on machines while the runner
    waits for the version table.
    """
    revalidate = _revalidator(expected, app_tables)

    def before(conn: Connection) -> None:
        revalidate(conn)
        if _version_table_exists(conn):
            conn.execute(text(f"LOCK TABLE {VERSION_TABLE} IN ROW EXCLUSIVE MODE"))
            conn.execute(text(f"SELECT version_num FROM {VERSION_TABLE} FOR UPDATE"))

    return before


def _postcondition(script: ScriptDirectory) -> Callable[[Connection], None]:
    """What alembic/env.py runs after the migrations, before committing.

    Raises PostconditionFailed, rolling the whole transaction back, unless
    the recorded revision is the head and every table and column the models
    define exists with the expected type and nullability. Anything extra (an
    index, a column) is not checked here, so it never blocks a deploy.
    """
    heads = tuple(sorted(script.get_heads()))
    expected = metadata_snapshot(Base.metadata)

    def verify(conn: Connection) -> None:
        problems: list[str] = []
        revisions = _read_revisions(conn)
        if revisions != heads:
            problems.append(
                f"{VERSION_TABLE} is {_describe_revisions(revisions)}, expected {', '.join(heads)}"
            )

        resolved = resolve_tables(conn, expected)
        inspector = inspect(conn)
        for table, shape in sorted(expected.items()):
            if table not in resolved:
                problems.append(f"table {table} is missing")
                continue
            actual = {
                column["name"]: (column["type"].compile(dialect=conn.dialect), bool(column["nullable"]))
                for column in inspector.get_columns(table, schema=resolved[table].schema)
            }
            for column, want in sorted(shape["columns"].items()):
                wanted = (want["type"], want["nullable"])
                have = actual.get(column)
                if have is None:
                    problems.append(f"column {table}.{column} is missing")
                elif have != wanted:
                    problems.append(
                        f"column {table}.{column} is {have[0]} {'NULL' if have[1] else 'NOT NULL'}, "
                        f"expected {wanted[0]} {'NULL' if wanted[1] else 'NOT NULL'}"
                    )

        if problems:
            raise PostconditionFailed(
                "after the migrations ran, the database did not have the schema they should "
                "produce; the transaction was rolled back and nothing was changed.\n"
                + "\n".join(f"  - {line}" for line in problems)
            )

    return verify


def _describe_revisions(revisions: tuple[str, ...] | None) -> str:
    if revisions is None:
        return "absent"
    if not revisions:
        return "empty"
    return ", ".join(revisions)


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


def _upgrade(
    config: Config,
    before: Callable[[Connection], None],
    after: Callable[[Connection], None],
    stamp: str | None,
) -> None:
    """alembic upgrade head, with the runner's checks inside its transaction."""
    config.attributes["before_migrations"] = before
    config.attributes["after_migrations"] = after
    if stamp:
        # alembic/env.py stamps inside the upgrade's transaction, so if the
        # upgrade fails the database is left unversioned, exactly as found.
        config.attributes["stamp_before_upgrade"] = stamp
    try:
        command.upgrade(config, "head")
    finally:
        config.attributes.pop("before_migrations", None)
        config.attributes.pop("after_migrations", None)
        config.attributes.pop("stamp_before_upgrade", None)


@dataclass(frozen=True)
class Plan:
    """What a run does with the database it found.

    ``action`` is the result a run reports: "current", "upgraded",
    "created" or "adopted". ``description`` says it in words.
    """

    action: str
    description: str


def _plan(state: DatabaseState, script: ScriptDirectory, baseline: MetaData) -> Plan:
    """Decide from the first inspection. Raises UnknownRevision or SchemaDrift."""
    heads = tuple(sorted(script.get_heads()))
    newest = ", ".join(heads)

    if state.revisions:
        known = {rev.revision for rev in script.walk_revisions()}
        unknown = [rev for rev in state.revisions if rev not in known]
        if unknown:
            raise UnknownRevision(
                f"{VERSION_TABLE} records revision(s) {', '.join(unknown)}, which this "
                f"release does not have (newest known: {newest}). "
                "Is the database ahead of this code? Nothing was changed."
            )
        if state.revisions == heads:
            return Plan("current", f"the database is at the newest revision, {newest}: nothing to do")
        return Plan(
            "upgraded",
            f"the database is at revision {', '.join(state.revisions)}: upgrade it to {newest}",
        )

    if not state.schema:
        return Plan("created", f"no application tables: create the schema from empty, up to {newest}")

    differences = diff_snapshots(metadata_snapshot(baseline), state.schema)
    if differences:
        raise SchemaDrift(
            f"the database has application tables but no recorded revision, and they "
            f"differ from baseline revision {BASELINE_REVISION}. Nothing was changed.\n"
            + "\n".join(f"  - {line}" for line in differences)
        )
    return Plan(
        "adopted",
        f"unversioned tables match baseline revision {BASELINE_REVISION}: stamp it and "
        f"upgrade to {newest}, in one transaction",
    )


def _app_tables(baseline: MetaData) -> set[str]:
    return set(baseline.tables) | set(Base.metadata.tables)


def _migrate_once(config: Config, script: ScriptDirectory, database_url: str, lock_timeout: str) -> str:
    baseline = baseline_metadata(script)
    app_tables = _app_tables(baseline)
    state = asyncio.run(_inspect(database_url, lock_timeout, app_tables))
    plan = _plan(state, script, baseline)
    logger.info("%s", plan.description)

    if plan.action != "current":
        stamp = BASELINE_REVISION if plan.action == "adopted" else None
        _upgrade(
            config,
            _before_migrations(state, app_tables),
            _postcondition(script),
            stamp=stamp,
        )
    return plan.action


def check(
    database_url: str,
    *,
    lock_timeout: str = LOCK_TIMEOUT,
    attempts: int = MAX_ATTEMPTS,
    retry_delay: float = RETRY_DELAY,
) -> Plan:
    """An initial classification: what a real run would do with the database
    as it is now, without changing it.

    Reads the database in a read-only transaction and classifies it exactly
    as ``migrate`` does, retrying a read blocked by a lock the same way.
    Never calls Alembic, never takes the migration lock. It does not prove
    that a real run has the rights to alter tables, or that it will not meet
    lock contention. Raises SchemaDrift or UnknownRevision as a real run
    would, and LockTimeout when every read waited too long for a lock.
    """
    lock_timeout = validate_lock_timeout(lock_timeout)
    script = ScriptDirectory.from_config(alembic_config(database_url, lock_timeout))
    baseline = baseline_metadata(script)
    app_tables = _app_tables(baseline)

    def read() -> DatabaseState:
        return asyncio.run(_inspect(database_url, lock_timeout, app_tables, read_only=True))

    state, _ = _with_retries(read, lock_timeout=lock_timeout, attempts=attempts, retry_delay=retry_delay)
    return _plan(state, script, baseline)


def _retry_reason(exc: DBAPIError) -> str | None:
    """Why the attempt may be retried, or None when it may not."""
    error = exc.orig
    while error is not None:
        reason = _RETRYABLE.get(getattr(error, "sqlstate", None))
        if reason:
            return reason
        error = error.__cause__
    return None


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
    lock_timeout = validate_lock_timeout(lock_timeout)
    config = alembic_config(database_url, lock_timeout)
    script = ScriptDirectory.from_config(config)

    action, attempt = _with_retries(
        lambda: _migrate_once(config, script, database_url, lock_timeout),
        lock_timeout=lock_timeout,
        attempts=attempts,
        retry_delay=retry_delay,
    )
    return MigrationResult(action=action, attempts=attempt)


def _with_retries(
    operation: Callable[[], T], *, lock_timeout: str, attempts: int, retry_delay: float
) -> tuple[T, int]:
    """Run ``operation``, again after a lock timeout or deadlock, up to
    ``attempts`` times. Returns its result and the attempt that succeeded."""
    if attempts < 1:
        raise ValueError("attempts must be at least 1")
    for attempt in range(1, attempts + 1):
        try:
            return operation(), attempt
        except DBAPIError as exc:
            reason = _retry_reason(exc)
            if reason is None:
                raise
            if attempt == attempts:
                raise LockTimeout(
                    f"{reason} on the last attempt; locks were not obtained on any of "
                    f"{attempts} attempts (lock timeout {lock_timeout}). Another transaction "
                    "is holding a table the migration needs. Every attempt was rolled back; "
                    "nothing was changed."
                ) from exc
            delay = retry_delay * attempt
            logger.warning(
                "%s (attempt %d of %d); the attempt was rolled back, retrying in %.1fs",
                reason,
                attempt,
                attempts,
                delay,
            )
            time.sleep(delay)
    raise AssertionError("unreachable")


def _redacted(database_url: str) -> str:
    try:
        return make_url(database_url).render_as_string(hide_password=True)
    except Exception:
        return "<unparseable DATABASE_URL>"


def _run_check(database_url: str, lock_timeout: str, attempts: int, retry_delay: float) -> int:
    logger.info("checking %s (read-only: nothing will be changed)", _redacted(database_url))
    try:
        plan = check(
            database_url, lock_timeout=lock_timeout, attempts=attempts, retry_delay=retry_delay
        )
    except MigrationError as exc:
        logger.error("%s", exc)
        logger.error("check: a real run would stop here (exit %d)", exc.exit_code)
        return exc.exit_code
    except Exception:
        logger.exception("check failed")
        return EXIT_FAILED
    logger.info("a real run would find %s", plan.description)
    logger.info("check: %s", plan.action)
    return EXIT_OK


def _lock_timeout_argument(value: str) -> str:
    try:
        return validate_lock_timeout(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m app.db.migrate",
        description="Bring the database at DATABASE_URL to the newest migration.",
    )
    parser.add_argument(
        "--lock-timeout",
        default=LOCK_TIMEOUT,
        type=_lock_timeout_argument,
        help=f"Postgres lock_timeout for each attempt, at least 1ms (default {LOCK_TIMEOUT})",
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
    parser.add_argument(
        "--check",
        action="store_true",
        help="only inspect, in a read-only transaction, and report what a real run would "
        "do; change nothing. Exits 0 if a real run would go ahead, 3 on schema drift, "
        "4 on an unknown revision, 5 if every read waited too long for a lock. Retries "
        "a blocked read like a real run",
    )
    args = parser.parse_args(argv)
    if args.attempts < 1:
        parser.error("--attempts must be at least 1")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    database_url = settings.database_url
    if args.check:
        return _run_check(database_url, args.lock_timeout, args.attempts, args.retry_delay)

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
