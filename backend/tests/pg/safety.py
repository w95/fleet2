"""Safety guard for the Postgres test tier.

The tier drops, creates and truncates tables, so it must only ever touch a
database whose name ends in ``_test``. The name is checked twice:

* before connecting, on the database the driver would actually be given
  (a ``?database=`` query parameter overrides the path of the URL, and an
  empty name lets asyncpg fall back to ``PGDATABASE``);
* after connecting, on what the server reports as ``current_database()``.
"""

from sqlalchemy import text
from sqlalchemy.dialects.postgresql.asyncpg import PGDialect_asyncpg
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncConnection

TEST_DB_SUFFIX = "_test"


class UnsafeTestDatabase(RuntimeError):
    """The configured database is not one the test tier may modify."""


def effective_database(url: URL) -> str | None:
    """The database name asyncpg will be asked to connect to."""
    _, connect_kwargs = PGDialect_asyncpg().create_connect_args(url)
    return connect_kwargs.get("database")


def require_test_database(raw_url: str) -> URL:
    """Validate a TEST_DATABASE_URL and return it with the asyncpg driver.

    Raises UnsafeTestDatabase unless the URL is a Postgres URL whose
    effective database name ends in ``_test``. Never connects.
    """
    try:
        url = make_url(raw_url)
    except ArgumentError as exc:
        raise UnsafeTestDatabase(f"TEST_DATABASE_URL is not a database URL: {exc}") from None

    if url.get_backend_name() != "postgresql":
        raise UnsafeTestDatabase(
            f"TEST_DATABASE_URL must be a Postgres URL, got backend {url.get_backend_name()!r}"
        )
    url = url.set(drivername="postgresql+asyncpg")

    database = effective_database(url)
    if not database or not database.endswith(TEST_DB_SUFFIX):
        raise UnsafeTestDatabase(
            f"refusing to run the Postgres test tier against database {database!r}: "
            f"its name must end in {TEST_DB_SUFFIX!r}"
        )
    return url


async def assert_test_database(conn: AsyncConnection) -> str:
    """Check the server-side database name before anything is modified."""
    name = (await conn.execute(text("SELECT current_database()"))).scalar_one()
    if not name or not name.endswith(TEST_DB_SUFFIX):
        raise UnsafeTestDatabase(
            f"connected to database {name!r}, whose name does not end in {TEST_DB_SUFFIX!r}; "
            "refusing to modify it"
        )
    return name
