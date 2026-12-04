"""A database that stops answering for a while (the Postgres container is
paused, as in a network partition): requests during the stall, and the stack
afterwards."""

import time

import httpx
import pytest

from conftest import wait_settled
from harness import KEY_A, KEY_B, wait_until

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
    # No server-side bound: the client's own timeout ends the request.
    assert stall["create"] == "client timed out"
    assert stall["create_seconds"] >= CLIENT_TIMEOUT - 1


def test_the_stack_recovers_after_the_stall(stall, control, db, fly):
    assert control.healthy()
    s = control.create_ok(KEY_A, ttl=300)
    assert control.release(s["id"]).json() == {"status": "released"}


@pytest.mark.xfail(strict=True, reason=(
    "F1: a POST /sessions whose client gave up during a database stall "
    "completes when the database answers again: a live session nobody "
    "received holds a machine until its TTL (no statement or connection "
    "timeout on the request path; pool_manager.create_session)"))
def test_no_session_is_created_for_a_client_that_gave_up(stall):
    orphans = [s for s in stall["new_sessions"] if s["status"] == "live"]
    assert orphans == [], [(s["id"], s["created_at"]) for s in orphans]
