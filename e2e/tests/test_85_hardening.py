"""HSTS on the control plane's responses, and every application container
running as the unprivileged user its image declares (uid 10001)."""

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
    uids = proc_uids(docker, service)
    assert uids, "no process read"
    # The exec'd grep runs as the image's user too.
    assert uids == {10001}, uids


def test_the_release_command_ran_as_the_image_user(docker):
    assert docker.inspect("migrate")["Config"]["User"] == "10001:10001"


# A NUL byte in an ID reaches Postgres, which refuses it: an unhandled error.
NUL_IDS = [
    ("/sessions/abc%00def", KEY_A),
    ("/internal/resolve/abc%00def", INTERNAL),
    ("/api/ui/machines/abc%00def", ADMIN),
]


@pytest.mark.xfail(strict=True, reason=(
    "F6: an ID with a NUL byte answers 500 (asyncpg refuses the string; "
    "nothing validates path IDs: routers/sessions.py, internal.py, ui.py)"))
@pytest.mark.parametrize("path,token", NUL_IDS)
def test_a_malformed_id_is_not_found(control, path, token):
    r = control.get(path, token)
    assert r.status_code in (404, 422), (r.status_code, r.text)


@pytest.mark.xfail(strict=True, reason=(
    "F7: a 500 carries no HSTS header: the header is added by an "
    "@app.middleware('http') function, inside Starlette's "
    "ServerErrorMiddleware, which builds the 500 (main.py)"))
def test_a_server_error_carries_hsts(control):
    r = control.get(NUL_IDS[0][0], KEY_A)
    assert r.status_code == 500  # see F6
    assert r.text == "Internal Server Error"  # nothing leaked
    assert r.headers.get("strict-transport-security") == HSTS
