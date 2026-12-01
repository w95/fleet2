"""What the migration runner refuses before it looks at any database.

No database is needed here, and none may be contacted.
"""

import pytest

import app.db.migrate as runner
from app.db.migrate import (
    UnsupportedServer,
    check,
    main,
    migrate,
    validate_lock_timeout,
)

# Nothing listens on port 1.
NOWHERE = "postgresql+asyncpg://u:p@127.0.0.1:1/nowhere_test"


@pytest.fixture
def no_database(monkeypatch):
    """Fail if the runner gets as far as creating an engine.

    The configured URL is replaced too, so that a runner which wrongly
    carries on can never reach a real server.
    """
    attempted = []

    def refuse(*args, **kwargs):
        attempted.append(args)
        raise AssertionError("the runner tried to connect")

    monkeypatch.setattr(runner.settings, "database_url", NOWHERE)
    monkeypatch.setattr(runner, "create_async_engine", refuse)
    return attempted


@pytest.mark.parametrize("value", ["5s", "500ms", "1", "2 min", "1000us"])
def test_lock_timeout_of_at_least_a_millisecond_is_accepted(value):
    assert validate_lock_timeout(value) == value


@pytest.mark.parametrize("value", ["0", "0s", "0.4", "999us", "abc", "-1s"])
def test_lock_timeout_that_would_not_bound_the_wait_is_refused(value):
    with pytest.raises(ValueError, match="lock timeout"):
        validate_lock_timeout(value)


@pytest.mark.parametrize("call", [migrate, check], ids=["migrate", "check"])
def test_library_calls_refuse_a_zero_lock_timeout(no_database, call):
    with pytest.raises(ValueError, match="lock timeout"):
        call(NOWHERE, lock_timeout="0")

    assert no_database == []


@pytest.mark.parametrize("mode", [[], ["--check"]], ids=["migrate", "check"])
def test_cli_refuses_a_zero_lock_timeout(no_database, capsys, mode):
    with pytest.raises(SystemExit) as exited:
        main([*mode, "--lock-timeout", "0"])

    assert exited.value.code == 2
    assert "lock timeout '0' is below 1ms" in capsys.readouterr().err
    assert no_database == []


@pytest.mark.parametrize("version", [(9, 6), (11, 9), None], ids=["9.6", "11.9", "unknown"])
def test_server_older_than_12_is_refused(version):
    with pytest.raises(UnsupportedServer, match="needs Postgres 12 or newer") as raised:
        runner._require_supported_server(version)

    assert raised.value.exit_code == 1


@pytest.mark.parametrize("version", [(12, 0), (16, 4)], ids=["12.0", "16.4"])
def test_server_12_or_newer_is_accepted(version):
    runner._require_supported_server(version)
