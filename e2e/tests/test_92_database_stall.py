"""A database that stops answering for a while (the Postgres container is
paused, as in a network partition): requests during the stall, and the stack
afterwards."""

import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest

from conftest import wait_settled
from harness import CONTROL, KEY_A, KEY_B, Control, wait_until

pytestmark = pytest.mark.disruptive

STALL_SECONDS = 20
CLIENT_TIMEOUT = 10


@pytest.fixture(scope="module")
def stall(request):
    db, fly, control, docker = (request.getfixturevalue(n) for n in ("db", "fly", "control", "docker"))
    wait_settled(db, fly)
    before = {s["id"] for s in db.query("SELECT id FROM sessions")}
    seen = {}
    docker.pause("postgres")
    began = time.time()
    try:
        try:
            r = control.http.post("/sessions", headers={"Authorization": f"Bearer {KEY_A}"},
                                  json={"ttl": 600}, timeout=CLIENT_TIMEOUT)
            seen["create"] = (r.status_code, r.text)
        except httpx.TimeoutException:
            seen["create"] = "client timed out"
        seen["create_seconds"] = time.time() - began
        wait_until(lambda: time.time() - began >= STALL_SECONDS, STALL_SECONDS + 5,
                   what="the stall", interval=1.0)
    finally:
        docker.unpause("postgres")
    # Whatever the stalled request still does, it does now. The recovery
    # probe uses the other key, so it is not mistaken for that request.
    wait_until(lambda: control.create(KEY_B, ttl=300).status_code == 200, 60,
               what="sessions can be created again")
    seen["new_sessions"] = db.query(
        "SELECT * FROM sessions WHERE api_key = %s AND id <> ALL(%s) ORDER BY created_at",
        KEY_A, list(before))
    return seen


def test_requests_during_the_stall_do_not_answer(stall):
    # The server's own bound (pool_manager.CREATE_DEADLINE_SECONDS, 213s) is
    # longer than this client's: the client's timeout ends the request.
    assert stall["create"] == "client timed out"
    assert stall["create_seconds"] >= CLIENT_TIMEOUT - 1


def test_the_stack_recovers_after_the_stall(stall, control, db, fly):
    assert control.healthy()
    s = control.create_ok(KEY_A, ttl=300)
    assert control.release(s["id"]).json() == {"status": "released", "stop_confirmed": True}


def test_no_session_is_created_for_a_client_that_gave_up(stall, db, fly):
    """F1, fixed: the stalled request checks that its client is still
    connected before the commit that would make its session live, finds it
    gone, and commits nothing (or, had the commit landed during the stall,
    ends the session at once, reason client_gone)."""
    orphans = [s for s in stall["new_sessions"] if s["status"] == "live"]
    assert orphans == [], [(s["id"], s["created_at"]) for s in orphans]
    for s in stall["new_sessions"]:
        assert s["release_reason"] in ("client_gone", "create_deadline"), s
    # Nothing holds a machine for that request: once the recovery probe's
    # session is released (after the previous test), the pool settles with
    # every machine hot or cold and none assigned.
    assert not [m for m in db.machines() if m["pool"] == "assigned"
                and m["session_id"] in {s["id"] for s in stall["new_sessions"]}]
    wait_settled(db, fly)


# --- /ready during a stall ---

BURST = 60
READY_DEADLINE = 2.0  # app/routers/ready.py: READY_DEADLINE_SECONDS


@pytest.fixture(scope="module")
def ready_stall(request):
    """While Postgres is paused: one /ready, /health, then a burst of
    concurrent /ready calls with /health asked during it."""
    db, fly, docker = (request.getfixturevalue(n) for n in ("db", "fly", "docker"))
    wait_settled(db, fly)
    api = Control(CONTROL)
    seen = {}
    docker.pause("postgres")
    try:
        began = time.monotonic()
        r = api.http.get("/ready", timeout=15)
        seen["ready"] = (r, time.monotonic() - began)
        began = time.monotonic()
        seen["health"] = (api.http.get("/health", timeout=5), time.monotonic() - began)

        def probe(_):
            client = httpx.Client(base_url=CONTROL, timeout=20)
            start = time.monotonic()
            try:
                return client.get("/ready").status_code, time.monotonic() - start
            finally:
                client.close()

        with ThreadPoolExecutor(BURST + 1) as pool:
            burst = pool.map(probe, range(BURST))
            began = time.monotonic()
            health = api.http.get("/health", timeout=5)
            seen["health_during_burst"] = (health, time.monotonic() - began)
            seen["burst"] = list(burst)
    finally:
        docker.unpause("postgres")
    began = time.monotonic()
    wait_until(lambda: api.get("/ready").status_code == 200, 15, what="ready again")
    seen["ready_again"] = time.monotonic() - began
    began = time.monotonic()
    wait_until(lambda: api.get("/pool/status", KEY_A).status_code == 200, 15, what="the API answers again")
    seen["api_again"] = time.monotonic() - began
    return seen


def test_ready_answers_503_not_ready_within_its_deadline(ready_stall):
    r, took = ready_stall["ready"]
    assert r.status_code == 503, r.text
    body = r.json()
    assert body["status"] == "not_ready" and body["reason"] == "database"
    assert body["code"] == "not_ready"
    assert body["request_id"] == r.headers["x-request-id"]
    assert "detail" in body
    assert took <= READY_DEADLINE + 1.5, took


def test_health_stays_200_during_the_stall(ready_stall):
    for key in ("health", "health_during_burst"):
        r, took = ready_stall[key]
        assert r.status_code == 200 and took < 1.0, (key, took)


def test_a_burst_of_ready_calls_answers_promptly(ready_stall):
    burst = ready_stall["burst"]
    assert {status for status, _ in burst} <= {503}, burst
    # Single flight: every caller is answered from a check that is bounded,
    # so none waits much more than one deadline (plus the one in flight).
    assert max(took for _, took in burst) <= 2 * READY_DEADLINE + 2, sorted(t for _, t in burst)[-5:]


def test_the_api_is_not_exhausted_after_the_stall(ready_stall):
    assert ready_stall["ready_again"] <= 5, ready_stall["ready_again"]
    assert ready_stall["api_again"] <= 5, ready_stall["api_again"]
