"""Database engine and session management."""

import ssl as _ssl

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings

# Strip query params that asyncpg doesn't understand and disable SSL
# for Fly.io internal connections.
_db_url = settings.database_url.split("?")[0]
_connect_args: dict = {}
if "flycast" in _db_url or ".internal" in _db_url:
    _connect_args["ssl"] = False

engine = create_async_engine(
    _db_url,
    echo=False,
    pool_size=10,
    max_overflow=20,
    connect_args=_connect_args,
)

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
