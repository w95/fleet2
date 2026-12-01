"""Which tests each marker selection picks up.

Everything here only collects or dry-runs: no test is executed by the child
processes, so the real-Fly tests are never run.
"""

import os
import subprocess
import sys
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = BACKEND_DIR.parent

INTEGRATION_PREFIX = "tests/test_integration.py::"
POSTGRES_PREFIX = "tests/pg/"


def _env() -> dict[str, str]:
    env = os.environ.copy()
    for name in ("PYTEST_ADDOPTS", "MAKEFLAGS", "MFLAGS", "MAKELEVEL"):
        env.pop(name, None)
    # A token being present must make no difference to what gets selected.
    env["FLY_API_TOKEN"] = "dummy-not-a-real-token"
    return env


def _collect(*pytest_args: str) -> list[str]:
    """Node ids a pytest run with these arguments would execute."""
    result = subprocess.run(
        # --collect-only is fixed here: `-m integration` must never run.
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider", *pytest_args],
        cwd=BACKEND_DIR,
        env=_env(),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return [line for line in result.stdout.splitlines() if "::" in line]


def test_default_selection_leaves_out_integration_and_postgres():
    items = _collect()

    assert items
    assert not [i for i in items if i.startswith(INTEGRATION_PREFIX)]
    assert not [i for i in items if i.startswith(POSTGRES_PREFIX)]


def test_integration_marker_selects_only_integration_tests():
    items = _collect("-m", "integration")

    assert len(items) == 4, items
    assert all(i.startswith(INTEGRATION_PREFIX) for i in items), items


def test_postgres_marker_selects_only_the_pg_directory():
    items = _collect("-m", "postgres")

    assert items
    assert all(i.startswith(POSTGRES_PREFIX) for i in items), items


def test_make_test_states_the_marker_filter():
    result = subprocess.run(
        ["make", "-n", "test"],
        cwd=REPO_ROOT,
        env=_env(),
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert '-m "not integration and not postgres"' in result.stdout
