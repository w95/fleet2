"""Database engine and session management."""

import asyncio
import logging
import weakref

from sqlalchemy import event
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.config import settings
from app.db.url import normalize_database_url

logger = logging.getLogger(__name__)

# How long disposing of an engine may take before its connections are
# terminated, and how long it is then still awaited.
DISPOSE_SECONDS = 5.0
DISPOSE_GRACE_SECONDS = 1.0

# The connection records each tracked engine has opened (see
# ``track_connections``), by sync engine. Both levels are weak: a record
# holds its pool, and the pool holds the engine, so a strong set here would
# keep a disposed engine, its pool and its records alive for ever. While a
# connection is idle, checked out or closing, SQLAlchemy itself holds its
# record, which is the only time ``dispose_within`` needs it.
_records: "weakref.WeakKeyDictionary[object, weakref.WeakSet]" = (
    weakref.WeakKeyDictionary()
)


def track_connections(engine: AsyncEngine) -> None:
    """Remember the pool records of the connections ``engine`` opens, so
    ``dispose_within`` can reach every connection still open, checked out or
    not, including one the pool is in the middle of closing. Records whose
    connection is closed are dropped at each new connection, so the set
    stays as small as the pool."""
    records: weakref.WeakSet = weakref.WeakSet()
    _records[engine.sync_engine] = records

    @event.listens_for(engine.sync_engine, "connect")
    def _remember(dbapi_connection, connection_record) -> None:
        for closed in [r for r in records if r.dbapi_connection is None]:
            records.discard(closed)
        records.add(connection_record)


def _terminate_open_connections(engine) -> int:
    """Terminate, without waiting for anything, every driver connection a
    tracked engine still has open. Returns how many. Never raises."""
    sync_engine = getattr(engine, "sync_engine", None)
    records = _records.get(sync_engine) if sync_engine is not None else None
    count = 0
    for record in list(records or ()):
        dbapi_connection = record.dbapi_connection
        if dbapi_connection is None:
            continue
        try:
            driver = sync_engine.dialect.get_driver_connection(dbapi_connection)
            terminate = getattr(driver, "terminate", None)
            if callable(terminate):
                terminate()
                count += 1
        except Exception as e:  # pragma: no cover - defensive
            logger.warning(f"Could not terminate a connection of {engine!r}: {e!r}")
    return count


async def dispose_within(
    engine, seconds: float | None = None, grace: float | None = None
) -> bool:
    """Dispose of ``engine``'s pool, but never wait on it for ever.

    Closing a pooled connection waits for the server's goodbye; a connection
    whose server side is gone while the client never sees the socket close
    would make ``dispose()`` wait indefinitely. After ``seconds``
    (``DISPOSE_SECONDS``) a warning naming the engine is logged and every
    driver connection the engine still has open is terminated (for an
    engine passed to ``track_connections``), which ends such a wait; the
    dispose is then awaited ``grace`` (``DISPOSE_GRACE_SECONDS``) more and
    otherwise abandoned. Returns whether it completed. Never raises an
    ``Exception``."""
    seconds = DISPOSE_SECONDS if seconds is None else seconds
    grace = DISPOSE_GRACE_SECONDS if grace is None else grace
    disposing = asyncio.ensure_future(engine.dispose())
    disposing.add_done_callback(lambda t: t.cancelled() or t.exception())
    done, _ = await asyncio.wait({disposing}, timeout=seconds)
    if not done:
        terminated = _terminate_open_connections(engine)
        logger.warning(
            f"Disposing of {engine!r} did not finish within {seconds}s; "
            f"terminated {terminated} connection(s) still open"
        )
        done, _ = await asyncio.wait({disposing}, timeout=grace)
    if not done:
        disposing.cancel()
        logger.warning(f"Disposing of {engine!r} abandoned after {seconds + grace}s")
        return False
    if not disposing.cancelled() and disposing.exception() is not None:
        logger.warning(f"Disposing of {engine!r} failed: {disposing.exception()!r}")
    return True


# Same URL handling as the migrations (alembic/env.py).
_db_url, _connect_args = normalize_database_url(settings.database_url)

engine = create_async_engine(
    _db_url,
    echo=False,
    pool_size=10,
    max_overflow=20,
    connect_args=_connect_args,
)
track_connections(engine)

async_session_factory = async_sessionmaker(
    engine, class_=AsyncSession, expire_on_commit=False
)


async def get_db() -> AsyncSession:  # type: ignore[misc]
    """FastAPI dependency that yields a database session."""
    async with async_session_factory() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()
