"""The Postgres tier must only ever touch a database whose name ends in _test.

No database is needed here.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from tests.pg.safety import (
    UnsafeTestDatabase,
    assert_test_database,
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


def test_pg_tier_skips_without_database_url():
    result = _run_pg_tier(None)
    output = result.stdout + result.stderr

    assert result.returncode == 0, output
    summary = result.stdout.strip().splitlines()[-1]
    assert re.match(r"\d+ skipped(, \d+ warnings?)? in ", summary), output
