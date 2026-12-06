"""Database URL handling shared by the app engine and the migrations.

The app (app/db/engine.py) and Alembic (alembic/env.py) must connect the
same way, so both take their URL and driver options from here.
"""


def normalize_database_url(database_url: str) -> tuple[str, dict]:
    """Return the URL to give SQLAlchemy and the asyncpg connect arguments.

    Strips query parameters asyncpg does not understand (``?sslmode=...``
    as written by ``fly postgres attach``) and disables SSL for Fly.io
    private-network hosts (Flycast and ``.internal``), which do not offer it.
    """
    url = database_url.split("?")[0]
    connect_args: dict = {}
    if "flycast" in url or ".internal" in url:
        connect_args["ssl"] = False
    return url, connect_args
