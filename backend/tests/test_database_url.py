"""DATABASE_URL is required: no process guesses a database.

A default URL once sent a test run to an unrelated database on
localhost:5432. Without DATABASE_URL, or with it empty, the server, the
migration runner and Alembic stop at startup with one line naming the
variable. The entry points run here as child processes, exactly as they
are started, so what is checked is what an operator sees. No database is
needed and none is contacted: the only URL a child is given points at a
port nothing listens on.
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest
from pydantic import ValidationError

from sqlalchemy.engine import make_url

from app.config import DATABASE_URL_MISSING, Settings, load_settings, settings

BACKEND_DIR = Path(__file__).resolve().parents[1]

# Nothing listens on port 1; the runner fails at once on it.
NOWHERE = "postgresql+asyncpg://u:p@127.0.0.1:1/nowhere_test"

TIMEOUT = 60


@pytest.fixture
def no_database_url(monkeypatch, tmp_path):
    """No DATABASE_URL in the environment, and a working directory with no
    .env, so a developer's backend/.env cannot supply one."""
    for name in list(os.environ):
        if name.upper() == "DATABASE_URL":
            monkeypatch.delenv(name)
    monkeypatch.chdir(tmp_path)
    return tmp_path


def _child(args: list[str], cwd: Path, **env: str) -> subprocess.CompletedProcess:
    """Run ``python *args`` in ``cwd`` with the backend importable, without
    the DATABASE_URL the test session runs with, plus ``env``."""
    child_env = {k: v for k, v in os.environ.items() if k.upper() != "DATABASE_URL"}
    child_env["PYTHONPATH"] = str(BACKEND_DIR)
    child_env.update(env)
    return subprocess.run(
        [sys.executable, *args],
        cwd=cwd,
        env=child_env,
        capture_output=True,
        text=True,
        timeout=TIMEOUT,
    )


def _assert_refused(result: subprocess.CompletedProcess) -> None:
    """Exit 1 with exactly the one line, and no traceback."""
    assert result.returncode == 1, result.stderr
    assert result.stderr.splitlines() == [DATABASE_URL_MISSING], result.stderr
    assert result.stdout == ""


# --- The setting ------------------------------------------------------------


def test_the_setting_has_no_default():
    assert Settings.model_fields["database_url"].is_required()


def test_unit_tests_run_against_a_port_nothing_listens_on():
    # Set by tests/conftest.py before the app was imported: a literal
    # loopback address and port 1, never a name to resolve or a default port.
    url = make_url(settings.database_url)

    assert (url.host, url.port) == ("127.0.0.1", 1)


def test_the_message_names_the_variable_on_one_line():
    assert "DATABASE_URL" in DATABASE_URL_MISSING
    assert "\n" not in DATABASE_URL_MISSING


def test_missing_is_refused_with_the_one_line(no_database_url):
    with pytest.raises(SystemExit) as exited:
        load_settings()

    assert exited.value.code == DATABASE_URL_MISSING


@pytest.mark.parametrize("value", ["", " ", "\t"], ids=["empty", "space", "tab"])
def test_empty_is_refused_with_the_one_line(no_database_url, monkeypatch, value):
    monkeypatch.setenv("DATABASE_URL", value)

    with pytest.raises(SystemExit) as exited:
        load_settings()

    assert exited.value.code == DATABASE_URL_MISSING


def test_empty_in_dotenv_is_refused(no_database_url):
    (no_database_url / ".env").write_text("DATABASE_URL=\n")

    with pytest.raises(SystemExit) as exited:
        load_settings()

    assert exited.value.code == DATABASE_URL_MISSING


def test_the_environment_supplies_it(no_database_url, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", NOWHERE)

    assert load_settings().database_url == NOWHERE


def test_dotenv_in_the_working_directory_supplies_it(no_database_url):
    (no_database_url / ".env").write_text(f"DATABASE_URL={NOWHERE}\n")

    assert load_settings().database_url == NOWHERE


def test_the_environment_wins_over_dotenv(no_database_url, monkeypatch):
    other = "postgresql+asyncpg://u:p@127.0.0.1:1/other_test"
    (no_database_url / ".env").write_text(f"DATABASE_URL={other}\n")
    monkeypatch.setenv("DATABASE_URL", NOWHERE)

    assert load_settings().database_url == NOWHERE


def test_other_invalid_settings_still_raise_the_validation_error(no_database_url, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", NOWHERE)
    monkeypatch.setenv("WARM_POOL_MIN", "many")

    with pytest.raises(ValidationError, match="warm_pool_min"):
        load_settings()


# --- The server -------------------------------------------------------------


def test_server_refuses_to_start_without_it(no_database_url):
    # The image's command. PORT=0: the socket it binds first is ephemeral.
    _assert_refused(_child(["-m", "app.serve"], no_database_url, PORT="0"))


def test_server_refuses_to_start_with_it_empty(no_database_url):
    _assert_refused(_child(["-m", "app.serve"], no_database_url, PORT="0", DATABASE_URL=""))


def test_server_refuses_to_start_with_it_empty_in_dotenv(no_database_url):
    (no_database_url / ".env").write_text("DATABASE_URL=\n")

    _assert_refused(_child(["-m", "app.serve"], no_database_url, PORT="0"))


def test_the_app_module_refuses_to_import_without_it(no_database_url):
    # `uvicorn app.main:app` (make dev) imports this module first.
    _assert_refused(_child(["-c", "import app.main"], no_database_url))


def test_server_starts_with_it_set(no_database_url):
    # The app imports and answers without contacting the database: the
    # engine connects on first use, and the lifespan (which would) is not
    # run by a TestClient used without a context manager.
    script = (
        "from fastapi.testclient import TestClient\n"
        "from app.main import app\n"
        "print(TestClient(app).get('/health').status_code)\n"
    )
    result = _child(["-c", script], no_database_url, DATABASE_URL=NOWHERE)

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "200"
    assert DATABASE_URL_MISSING not in result.stderr


# --- The migration runner (Fly's release command) ---------------------------


@pytest.mark.parametrize("mode", [[], ["--check"]], ids=["migrate", "check"])
def test_runner_refuses_to_start_without_it(no_database_url, mode):
    _assert_refused(_child(["-m", "app.db.migrate", *mode], no_database_url))


@pytest.mark.parametrize("mode", [[], ["--check"]], ids=["migrate", "check"])
def test_runner_refuses_to_start_with_it_empty(no_database_url, mode):
    _assert_refused(_child(["-m", "app.db.migrate", *mode], no_database_url, DATABASE_URL=""))


@pytest.mark.parametrize(
    "mode, says",
    [([], "migrating"), (["--check"], "checking")],
    ids=["migrate", "check"],
)
def test_runner_uses_it_when_set(no_database_url, mode, says):
    # It gets as far as connecting to the URL it was given (redacted in the
    # log), and fails there: nothing listens on port 1.
    result = _child(
        ["-m", "app.db.migrate", *mode, "--attempts", "1"], no_database_url, DATABASE_URL=NOWHERE
    )

    assert result.returncode == 1, result.stderr
    assert f"{says} postgresql+asyncpg://u:***@127.0.0.1:1/nowhere_test" in result.stderr
    assert DATABASE_URL_MISSING not in result.stderr


def test_runner_reads_it_from_dotenv(no_database_url):
    (no_database_url / ".env").write_text(f"DATABASE_URL={NOWHERE}\n")

    result = _child(["-m", "app.db.migrate", "--check", "--attempts", "1"], no_database_url)

    assert "checking postgresql+asyncpg://u:***@127.0.0.1:1/nowhere_test" in result.stderr
    assert DATABASE_URL_MISSING not in result.stderr


# --- Alembic run by hand ----------------------------------------------------


def _alembic_ini(directory: Path) -> Path:
    """The backend's alembic.ini with absolute paths, so Alembic can run in
    a directory with no .env."""
    text = (BACKEND_DIR / "alembic.ini").read_text()
    text = text.replace(
        "script_location = alembic", f"script_location = {BACKEND_DIR / 'alembic'}"
    ).replace("prepend_sys_path = .", f"prepend_sys_path = {BACKEND_DIR}")
    ini = directory / "alembic.ini"
    ini.write_text(text)
    return ini


@pytest.mark.parametrize("command", [["check"], ["upgrade", "head"]], ids=["check", "upgrade"])
def test_alembic_refuses_to_start_without_it(no_database_url, command):
    ini = _alembic_ini(no_database_url)

    _assert_refused(_child(["-m", "alembic", "-c", str(ini), *command], no_database_url))
