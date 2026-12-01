"""Alembic environment configuration for async migrations.

The database URL is DATABASE_URL (app settings), normalised exactly as the
app normalises it (app/db/url.py). The migration runner (app.db.migrate)
passes its own URL and lock timeout through ``config.attributes`` instead.

Every migration runs with a lock timeout: adding a column needs a brief
exclusive lock, and a statement queued behind a long transaction would block
every query that arrives after it. The runner retries on timeout.
"""

import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool, text
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import settings
from app.db.models import Base
from app.db.url import normalize_database_url

# Used when Alembic is run by hand (alembic upgrade head). The runner passes
# its own value, which defaults to the same.
DEFAULT_LOCK_TIMEOUT = "5s"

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
_lock_timeout = config.attributes.get("lock_timeout") or DEFAULT_LOCK_TIMEOUT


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
    # Session-level, so it outlasts this commit and covers the migration
    # transaction Alembic opens below.
    connection.execute(
        text("SELECT set_config('lock_timeout', :timeout, false)"),
        {"timeout": _lock_timeout},
    )
    connection.commit()

    _configure(connection=connection)
    with context.begin_transaction():
        # Adoption (set by the runner): record the baseline in the same
        # transaction as the upgrade, so a failed upgrade leaves the database
        # exactly as it was, unversioned.
        stamp = config.attributes.get("stamp_before_upgrade")
        if stamp:
            context.get_context().stamp(context.script, stamp)
        context.run_migrations()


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
