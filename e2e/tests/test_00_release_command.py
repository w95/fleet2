"""The release command (``python -m app.db.migrate``, Fly's release_command)
from the real image: compose's ``migrate`` service ran it once on the empty
database before either instance started; a second run finds nothing to do."""

import pytest

from harness import DESIRED, WARM_MIN

EXPECTED_TABLES = {
    "alembic_version",
    "boot_time_metrics",
    "machine_state_transitions",
    "machines",
    "pool_config",
    "pool_events",
    "session_extensions",
    "sessions",
    "worker_leases",
}


def tables(db) -> set[str]:
    return {r["tablename"] for r in db.query("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")}


def test_first_run_created_the_schema_on_the_empty_database(docker, db):
    migrate = docker.inspect("migrate")
    assert migrate["State"]["Status"] == "exited"
    assert migrate["State"]["ExitCode"] == 0
    # Run exactly once (the runner starts with --no-deps), and it created
    # the schema from nothing.
    log = docker.logs("migrate")
    done = [line for line in log.splitlines() if "done: " in line]
    assert len(done) == 1 and "done: created" in done[0], log

    assert tables(db) == EXPECTED_TABLES
    assert db.one("SELECT version_num FROM alembic_version")["version_num"]


def test_the_pool_config_row_was_seeded_from_the_environment(db):
    config = db.pool_config()
    assert config["desired_pool_size"] == DESIRED
    assert config["warm_pool_min"] == WARM_MIN
    assert config["paused"] is False


def test_second_run_reports_nothing_to_do(docker, db):
    before = (tables(db), db.one("SELECT version_num FROM alembic_version"))
    code, log = docker.run_once("migrate", ["python", "-m", "app.db.migrate"], "migrate-again")
    assert code == 0, log
    assert "nothing to do" in log, log
    assert "done: current" in log, log
    assert (tables(db), db.one("SELECT version_num FROM alembic_version")) == before

    code, log = docker.run_once("migrate", ["python", "-m", "app.db.migrate", "--check"], "migrate-check")
    assert code == 0, log
    assert "check: current" in log, log


@pytest.mark.parametrize("module", ["app.db.migrate", "app.serve"])
@pytest.mark.parametrize("value", [None, ""], ids=["unset", "empty"])
def test_without_database_url_the_image_exits_with_one_line(docker, module, value):
    """The release command (and the server) refuse to start, with exactly
    one line naming DATABASE_URL and no value, rather than fall back to
    some database."""
    code, log = docker.run_once("migrate", ["python", "-m", module], "no-database-url",
                                timeout=60, env={"DATABASE_URL": value})
    lines = log.strip().splitlines()
    assert code == 1, (code, log)
    assert len(lines) == 1, log
    assert lines[0].startswith("DATABASE_URL is not set"), log
    assert "postgres:5432" not in log and "fleet:fleet" not in log
