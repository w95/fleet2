"""The Postgres tier must only ever touch a database whose name ends in _test.

No database is needed here.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from app.db.url import normalize_database_url
from tests.pg import safety
from tests.pg.safety import (
    UnsafeTestDatabase,
    assert_migration_target,
    assert_test_database,
    require_migration_target,
    require_test_database,
)

BACKEND_DIR = Path(__file__).resolve().parent.parent


@pytest.mark.parametrize(
    "raw_url, database",
    [
        ("postgresql+asyncpg://u:p@h:5432/fleet_test", "fleet_test"),
        ("postgresql://u:p@h/x_test", "x_test"),
    ],
)
def test_accepts_test_database_url(raw_url, database):
    url = require_test_database(raw_url)

    assert url.drivername == "postgresql+asyncpg"
    assert url.database == database


@pytest.mark.parametrize(
    "raw_url",
    [
        "postgresql+asyncpg://u:p@h:5432/fleet",
        "postgresql+asyncpg://u:p@h:5432/fleet_test_backup",
        "postgresql+asyncpg://u:p@h:5432/fleet_TEST",
        "postgresql+asyncpg://u:p@h:5432",
        # asyncpg would be handed "fleet", whatever the path says.
        "postgresql+asyncpg://u:p@h:5432/fleet_test?database=fleet",
        "sqlite+aiosqlite:///x_test",
        "not a database url",
    ],
    ids=[
        "no-suffix",
        "suffix-not-at-end",
        "suffix-wrong-case",
        "no-database",
        "query-overrides-database",
        "not-postgres",
        "garbage",
    ],
)
def test_refuses_unsafe_url(raw_url):
    with pytest.raises(UnsafeTestDatabase):
        require_test_database(raw_url)


# asyncpg would use fleet_test, but the migration runner drops the query and
# would use fleet. Only ever parsed here; nothing listens on port 1 either.
BYPASS_URL = "postgresql+asyncpg://u:p@127.0.0.1:1/fleet?database=fleet_test"


@pytest.fixture
def no_engines(monkeypatch):
    """Fail if the guard gets as far as creating an engine."""

    def refuse(*args, **kwargs):
        raise AssertionError("an engine was created for an unchecked URL")

    monkeypatch.setattr(safety, "create_async_engine", refuse)


@pytest.mark.parametrize(
    "raw_url",
    [
        BYPASS_URL,
        "postgresql+asyncpg://u:p@127.0.0.1:1/fleet_test?database=fleet_test",
        "postgresql+asyncpg://u:p@127.0.0.1:1/fleet_test?host=elsewhere",
        "postgresql+asyncpg://u:p@127.0.0.1:1/fleet_test?port=5432",
        "postgresql+asyncpg://u:p@127.0.0.1:1/fleet_test?ssl=disable",
        "postgresql://u:p@127.0.0.1:1/fleet_test?sslmode=require",
    ],
    ids=["bypass", "database", "host", "port", "ssl", "sslmode"],
)
def test_any_query_string_is_refused(no_engines, raw_url):
    with pytest.raises(UnsafeTestDatabase, match="must not carry a query string"):
        require_test_database(raw_url)


def test_validated_url_reads_the_same_to_every_consumer(no_engines):
    url = require_test_database("postgresql://u:p@127.0.0.1:1/fleet_test")

    rendered = url.render_as_string(hide_password=False)
    assert rendered == "postgresql+asyncpg://u:p@127.0.0.1:1/fleet_test"
    # What the migration runner would connect to.
    assert normalize_database_url(rendered)[0] == rendered
    assert require_migration_target(rendered) == rendered


def test_migration_target_is_judged_as_the_runner_reads_it(no_engines):
    with pytest.raises(UnsafeTestDatabase, match="refusing to migrate database 'fleet'"):
        require_migration_target(BYPASS_URL)


async def test_migration_target_is_refused_before_connecting(no_engines):
    with pytest.raises(UnsafeTestDatabase, match="refusing to migrate database 'fleet'"):
        await assert_migration_target(BYPASS_URL)


class _UnusableEngine:
    """Stands in for the tier's engine: any use fails the test."""

    def __getattr__(self, name):
        raise AssertionError(f"the engine was used ({name}) before the URL was checked")


async def test_schema_setup_refuses_the_bypass_before_touching_the_database(
    no_engines, monkeypatch
):
    # The Postgres tier's schema setup hands its URL to the migration runner;
    # it must refuse this one before dropping or migrating anything.
    from sqlalchemy.engine import make_url

    from tests.pg import conftest as pg_conftest

    monkeypatch.setitem(pg_conftest._schema, "ready", False)

    with pytest.raises(UnsafeTestDatabase, match="refusing to migrate database 'fleet'"):
        await pg_conftest._reset_database(_UnusableEngine(), make_url(BYPASS_URL))


class _FakeConnection:
    """Answers ``SELECT current_database()`` with a fixed name."""

    def __init__(self, database: str) -> None:
        self.database = database

    async def execute(self, statement):
        database = self.database

        class Result:
            def scalar_one(self):
                return database

        return Result()


async def test_server_side_check_refuses_other_database():
    with pytest.raises(UnsafeTestDatabase):
        await assert_test_database(_FakeConnection("fleet"))


async def test_server_side_check_accepts_test_database():
    assert await assert_test_database(_FakeConnection("fleet_test")) == "fleet_test"


def _run_pg_tier(database_url: str | None) -> subprocess.CompletedProcess:
    """Run the Postgres tier in a child pytest with the given TEST_DATABASE_URL."""
    env = os.environ.copy()
    env.pop("PYTEST_ADDOPTS", None)
    env.pop("TEST_DATABASE_URL", None)
    if database_url is not None:
        env["TEST_DATABASE_URL"] = database_url
    return subprocess.run(
        [sys.executable, "-m", "pytest", "-m", "postgres", "-q", "-p", "no:cacheprovider", "tests/pg/"],
        cwd=BACKEND_DIR,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_pg_tier_refuses_non_test_database_before_connecting():
    # Nothing listens on port 1: an attempt to connect would show up as a
    # connection error instead of the refusal.
    result = _run_pg_tier("postgresql+asyncpg://fleet:fleet@127.0.0.1:1/fleet")
    output = result.stdout + result.stderr

    assert result.returncode != 0, output
    assert "refusing to run the Postgres test tier against database 'fleet'" in output
    assert "ConnectionRefusedError" not in output
    assert not re.search(r"\b\d+ (passed|skipped)\b", output), output


def test_pg_tier_refuses_a_query_string_before_connecting():
    result = _run_pg_tier("postgresql+asyncpg://fleet:fleet@127.0.0.1:1/fleet_test?host=127.0.0.1")
    output = result.stdout + result.stderr

    assert result.returncode != 0, output
    assert "must not carry a query string (host)" in output
    assert "ConnectionRefusedError" not in output
    assert not re.search(r"\b\d+ (passed|skipped)\b", output), output


def test_pg_tier_skips_without_database_url():
    result = _run_pg_tier(None)
    output = result.stdout + result.stderr

    assert result.returncode == 0, output
    summary = result.stdout.strip().splitlines()[-1]
    assert re.match(r"\d+ skipped(, \d+ warnings?)? in ", summary), output
