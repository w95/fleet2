"""Safety guard for the Postgres test tier.

The tier drops, creates and truncates tables, so it must only ever touch a
database whose name ends in ``_test``. The name is checked twice:

* before connecting, on the database the driver would actually be given
  (a ``?database=`` query parameter overrides the path of the URL, and an
  empty name lets asyncpg fall back to ``PGDATABASE``);
* after connecting, on what the server reports as ``current_database()``.

``require_test_database`` refuses any query string: asyncpg reads
``?database=``, ``?host=`` and the like from it, while the migration runner
drops it before connecting (app/db/url.py), so the two would reach different
databases or servers. The tests need none. It returns the URL in a canonical
form, the database in the path, and only that URL is used from then on;
``assert_migration_target`` checks exactly the connection the runner will
make before the tests hand it a URL.
"""

from sqlalchemy import text
from sqlalchemy.dialects.postgresql.asyncpg import PGDialect_asyncpg
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from sqlalchemy.pool import NullPool

from app.db.url import normalize_database_url

TEST_DB_SUFFIX = "_test"


class UnsafeTestDatabase(RuntimeError):
    """The configured database is not one the test tier may modify."""


def effective_database(url: URL) -> str | None:
    """The database name asyncpg will be asked to connect to."""
    _, connect_kwargs = PGDialect_asyncpg().create_connect_args(url)
    return connect_kwargs.get("database")


def require_test_database(raw_url: str) -> URL:
    """Validate a TEST_DATABASE_URL and return its canonical form.

    Raises UnsafeTestDatabase unless the URL is a Postgres URL whose
    effective database name ends in ``_test``. The result uses the asyncpg
    driver, names that database in its path and has no query string, so
    every consumer (asyncpg directly, or the runner, which drops the query)
    reaches the same database. Never connects.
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
    if url.query:
        raise UnsafeTestDatabase(
            "TEST_DATABASE_URL must not carry a query string "
            f"({', '.join(sorted(url.query))}): asyncpg would honour it and the "
            "migration runner would drop it, so the two could reach different databases"
        )

    database = effective_database(url)
    if not database or not database.endswith(TEST_DB_SUFFIX):
        raise UnsafeTestDatabase(
            f"refusing to run the Postgres test tier against database {database!r}: "
            f"its name must end in {TEST_DB_SUFFIX!r}"
        )
    return url.set(database=database, query={})


def require_migration_target(database_url: str) -> str:
    """Refuse a URL the runner would use against a non-test database.

    Checks the database the runner itself would connect to: the URL after
    app.db.url.normalize_database_url, which drops the query string. Returns
    the URL unchanged. Never connects.
    """
    normalized, _ = normalize_database_url(database_url)
    try:
        url = make_url(normalized)
    except ArgumentError as exc:
        raise UnsafeTestDatabase(f"not a database URL: {exc}") from None
    database = effective_database(url.set(drivername="postgresql+asyncpg"))
    if not database or not database.endswith(TEST_DB_SUFFIX):
        raise UnsafeTestDatabase(
            f"refusing to migrate database {database!r}: the migration runner would "
            f"connect to it, and its name does not end in {TEST_DB_SUFFIX!r}"
        )
    return database_url


async def assert_migration_target(database_url: str) -> str:
    """Connect exactly as the runner will and check the server-side name.

    Refuses a non-test target before connecting (require_migration_target),
    then checks ``current_database()`` on a connection made with the
    runner's own URL handling. Returns the URL unchanged.
    """
    require_migration_target(database_url)
    normalized, connect_args = normalize_database_url(database_url)
    engine = create_async_engine(normalized, poolclass=NullPool, connect_args=connect_args)
    try:
        async with engine.connect() as conn:
            await assert_test_database(conn)
    finally:
        await engine.dispose()
    return database_url


async def assert_test_database(conn: AsyncConnection) -> str:
    """Check the server-side database name before anything is modified."""
    name = (await conn.execute(text("SELECT current_database()"))).scalar_one()
    if not name or not name.endswith(TEST_DB_SUFFIX):
        raise UnsafeTestDatabase(
            f"connected to database {name!r}, whose name does not end in {TEST_DB_SUFFIX!r}; "
            "refusing to modify it"
        )
    return name
