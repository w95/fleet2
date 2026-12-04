"""Alembic environment configuration for async migrations.

The database URL is DATABASE_URL (app settings), normalised exactly as the
app normalises it (app/db/url.py). It is required: without it, or with it
empty, importing app.config stops Alembic with one line naming it. The
migration runner (app.db.migrate) passes its own URL and lock timeout
through ``config.attributes`` instead, with checks to run inside the
migration transaction.

Every migration transaction starts the same way, before it touches any
table, the version table included:

1. a transaction-local lock timeout. Adding a column needs a brief exclusive
   lock, and a statement queued behind a long transaction would block every
   query that arrives after it. The runner retries on timeout. Being local
   to the transaction, it holds behind a transaction-mode pooler too;
2. a transaction-level advisory lock, so that only one migration runs at a
   time;
3. the runner's check that the database is still as it first found it,
   which also takes the version table's locks before anything is altered.

After the migrations and before the commit, the runner's postcondition
checks the result; if it fails, the whole transaction rolls back.
"""

import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool, text
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import settings
from app.db.migrate import LOCK_TIMEOUT, MIGRATION_LOCK_KEY
from app.db.models import Base
from app.db.url import normalize_database_url

config = context.config

# The runner configures logging itself; fileConfig would replace its handlers.
if config.config_file_name is not None and config.attributes.get(
    "configure_logger", True
):
    fileConfig(config.config_file_name, disable_existing_loggers=False)

target_metadata = Base.metadata

_database_url, _connect_args = normalize_database_url(
    config.attributes.get("database_url") or settings.database_url
)
# Alembic run by hand (alembic upgrade head) uses the runner's default.
_lock_timeout = config.attributes.get("lock_timeout") or LOCK_TIMEOUT


def _configure(**kwargs) -> None:
    context.configure(
        target_metadata=target_metadata,
        # alembic check also compares server defaults: the rollout relies on
        # them (machines.generation) while the previous release still runs.
        compare_server_default=True,
        **kwargs,
    )


def run_migrations_offline() -> None:
    """Run migrations in 'offline' mode."""
    _configure(
        url=_database_url,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection):
    _configure(connection=connection)
    with context.begin_transaction():
        connection.execute(
            text("SELECT set_config('lock_timeout', :timeout, true)"),
            {"timeout": _lock_timeout},
        )
        # Waits at most the lock timeout; the runner retries after that.
        connection.execute(
            text("SELECT pg_advisory_xact_lock(:key)"), {"key": MIGRATION_LOCK_KEY}
        )
        before = config.attributes.get("before_migrations")
        if before is not None:
            before(connection)

        # Adoption (set by the runner): record the baseline in the same
        # transaction as the upgrade, so a failed upgrade leaves the database
        # exactly as it was, unversioned.
        stamp = config.attributes.get("stamp_before_upgrade")
        if stamp:
            context.get_context().stamp(context.script, stamp)
        context.run_migrations()

        after = config.attributes.get("after_migrations")
        if after is not None:
            after(connection)


async def run_async_migrations() -> None:
    """Run migrations in 'online' mode with async engine."""
    connectable = create_async_engine(
        _database_url,
        poolclass=pool.NullPool,
        connect_args=_connect_args,
    )

    try:
        async with connectable.connect() as connection:
            await connection.run_sync(do_run_migrations)
    finally:
        await connectable.dispose()


def run_migrations_online() -> None:
    """Run migrations in 'online' mode."""
    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
