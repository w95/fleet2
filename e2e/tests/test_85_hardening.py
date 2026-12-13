"""HSTS on the control plane's responses, and every application container
running as the unprivileged user its image declares (uid 10001)."""

import time
import pytest

from harness import ADMIN, HSTS, INTERNAL, KEY_A

PATHS = [
    ("GET", "/health", None),
    ("GET", "/pool/status", KEY_A),
    ("POST", "/sessions", None),  # 401
    ("GET", "/sessions/" + "0" * 32, KEY_A),  # 404
    ("GET", "/api/ui/dashboard", ADMIN),
    ("GET", "/internal/resolve/" + "0" * 32, INTERNAL),  # 404
    ("GET", "/internal/resolve/x", None),  # 401
    ("GET", "/", None),  # the dashboard
]


@pytest.mark.parametrize("method,path,token", PATHS)
def test_responses_carry_hsts(control, method, path, token):
    r = control.http.request(method, path, headers={"Authorization": f"Bearer {token}"} if token else {})
    assert r.headers.get("strict-transport-security") == HSTS, (r.status_code, dict(r.headers))


def test_hsts_on_the_second_instance(control2):
    assert control2.get("/health").headers.get("strict-transport-security") == HSTS


def test_hsts_on_a_created_session(settled, control):
    r = control.create(KEY_A, ttl=300)
    assert r.status_code == 200
    assert r.headers.get("strict-transport-security") == HSTS


def proc_uids(docker, service) -> set[int]:
    """The real and effective UIDs of every process in the container, from
    /proc."""
    out = docker.exec(service, ["sh", "-c", "grep -h '^Uid:' /proc/[0-9]*/status"])
    uids = set()
    for line in out.splitlines():
        if line.startswith("Uid:"):
            uids.update(int(x) for x in line.split()[1:3])
    return uids


@pytest.mark.parametrize("service", ["control", "control2", "proxy"])
def test_running_containers_are_not_root(docker, service):
    if not docker.running(service):
        pytest.skip(f"{service} is not running")
    info = docker.inspect(service)
    assert info["Config"]["User"] == "10001:10001"
    # The exec'd grep runs as the image's user too. A process Docker has just
    # started for a healthcheck or an exec is root for an instant, before it
    # switches to the image's user, and one sample can catch it. Anything
    # that really runs as root is there in every sample.
    samples = []
    for _ in range(5):
        uids = proc_uids(docker, service)
        assert uids, "no process read"
        samples.append(uids)
        if uids == {10001}:
            break
        time.sleep(0.5)
    assert samples[-1] == {10001}, samples


def test_the_release_command_ran_as_the_image_user(docker):
    assert docker.inspect("migrate")["Config"]["User"] == "10001:10001"


# Control characters in a path ID. A NUL byte used to reach Postgres, which
# refuses it: an unhandled 500.
CONTROL_CHARACTER_IDS = [
    ("/sessions/abc%00def", KEY_A),
    ("/sessions/abc%0Adef", KEY_A),
    ("/internal/resolve/abc%00def", INTERNAL),
    ("/api/ui/machines/abc%00def", ADMIN),
    ("/api/ui/machines/abc%7Fdef", ADMIN),
]


@pytest.mark.parametrize("path,token", CONTROL_CHARACTER_IDS)
def test_an_id_with_a_control_character_is_not_found(control, path, token):
    """Was F6 (fixed): 500."""
    r = control.get(path, token)
    assert r.status_code == 404, (r.status_code, r.text)
    body = r.json()
    assert body["code"] == "not_found"
    assert body["request_id"] == r.headers["x-request-id"]
    assert r.headers.get("strict-transport-security") == HSTS


@pytest.fixture
def broken_metrics_table(db):
    """GET /api/ui/metrics fails in the database while a column it reads is
    renamed: a real unhandled error inside the application. The table is
    written only by cold starts, none of which run here."""
    db.execute("ALTER TABLE boot_time_metrics RENAME COLUMN total_ms TO total_ms_e2e")
    try:
        yield
    finally:
        db.execute("ALTER TABLE boot_time_metrics RENAME COLUMN total_ms_e2e TO total_ms")


def test_a_server_error_carries_hsts_and_a_request_id(settled, control, broken_metrics_table):
    """Was F7 (fixed): a 500 carried no HSTS header."""
    r = control.get("/api/ui/metrics", ADMIN, headers={"X-Request-ID": "e2e-five-hundred"})
    assert r.status_code == 500, r.text
    assert r.headers.get("strict-transport-security") == HSTS
    assert r.headers.get("x-request-id") == "e2e-five-hundred"
    body = r.json()
    assert body == {"detail": body["detail"], "code": "internal_error", "request_id": "e2e-five-hundred"}
    for internal in ("total_ms", "boot_time_metrics", "column", "asyncpg", "sqlalchemy", "Traceback"):
        assert internal not in r.text, r.text
