"""Fake-Fly failures while a session is allocated: a 500 or a hang on the
start of a cold machine, a 500 on the uncordon. The API answers with the
documented status (README: 503 when no machine is available, 502 when the
allocation fails), says nothing about the platform behind it, never hands
out an unreachable session, and every row ends where the dead watcher puts
it back."""

import time

import pytest

from conftest import wait_settled
from faults import leaked, only_cold_machines
from harness import KEY_A, proxy_get

# The dead watcher reconciles a starting row 180 seconds after it changed
# (the start, its wait and the browser's health wait), at its next pass
# (every 15 seconds).
RECONCILE_BOUND = 180 + 15 + 15


def test_uncordon_failing_fails_the_allocation_with_502(settled, control, db, fly):
    fly.fault("uncordon", count=3)
    began = time.time()
    r = control.create(KEY_A, ttl=300)
    assert r.status_code == 502, r.text
    assert time.time() - began < 45
    assert r.json()["code"] == "allocation_failed"
    detail = r.json()["detail"]
    assert "could not be made routable" in detail
    assert "the session was ended" in detail
    assert leaked(detail) == [], detail

    # Never handed out: the session was ended at once, its machine stopped.
    session = db.one("SELECT * FROM sessions ORDER BY created_at DESC LIMIT 1")
    assert (session["status"], session["release_reason"]) == ("released", "allocation_failed")
    machine = db.machine(session["machine_id"])
    assert machine["pool"] == "cold"
    assert fly.state(machine["id"]) == "stopped"
    assert proxy_get(session["id"], "/").status_code == 410
    uncordons = [c for c in fly.calls() if c["endpoint"] == "uncordon" and c["machine_id"] == machine["id"]]
    assert [c["status"] for c in uncordons[-3:]] == [500, 500, 500]


def test_a_start_failing_moves_on_to_another_cold_machine(settled, control, db, fly):
    only_cold_machines(control, db, fly, need=2)
    fly.fault("start", count=1)
    r = control.create(KEY_A, ttl=300)
    assert r.status_code == 200, r.text
    s = r.json()
    failed = [c for c in fly.calls() if c["endpoint"] == "start" and c["status"] == 500][-1]["machine_id"]
    assert failed != s["machine_id"]
    # The failed one stays starting for the dead watcher; on Fly it never started.
    assert db.machine(failed)["pool"] == "starting"
    assert fly.state(failed) == "stopped"
    assert proxy_get(s["id"], "/").json()["machine_id"] == s["machine_id"]


def test_a_start_that_hangs_moves_on_within_the_request_bound(control, db, fly):
    # The machine the previous scenario left starting stays so: two are cold.
    only_cold_machines(control, db, fly, need=2)
    fly.fault("start", mode="hang", seconds=45, count=1)
    began = time.time()
    r = control.create(KEY_A, ttl=300)
    took = time.time() - began
    assert r.status_code == 200, r.text
    # The start request is bounded at 30 seconds (README, Fly calls).
    assert 29 <= took <= 45, took
    hung = [c for c in fly.calls() if c["endpoint"] == "start" and c["fault"] == "hang"][-1]["machine_id"]
    assert hung != r.json()["machine_id"]
    assert db.machine(hung)["pool"] == "starting"
    assert fly.state(hung) == "stopped"


@pytest.fixture(scope="module")
def every_start_fails(request):
    """POST /sessions while every cold machine's start answers 500."""
    db, fly, control = (request.getfixturevalue(n) for n in ("db", "fly", "control"))
    only_cold_machines(control, db, fly, need=1)
    fly.fault("start", count=10)
    r = control.create(KEY_A, ttl=300)
    fly.clear_faults()
    return r


def test_no_startable_machine_answers_503(every_start_fails, db):
    r = every_start_fails
    assert r.status_code == 503, r.text
    assert r.json()["code"] == "pool_exhausted"
    assert r.json()["detail"].startswith("No machines available")
    assert db.live_sessions() == []
    assert all(m["pool"] == "starting" for m in db.machines())


def test_the_503_says_nothing_about_fly(every_start_fails):
    """Was F3 (fixed): the detail carried the Fly error's repr, with the
    Machines API URL and the app's name."""
    body = every_start_fails.json()
    assert body["detail"] == "No machines available (hot=0, cold exhausted)", body
    assert leaked(every_start_fails.text) == [], body
    assert set(body) == {"detail", "code", "request_id"}
    assert body["request_id"] == every_start_fails.headers["x-request-id"]


def test_every_row_recovers(db, fly):
    """The machines left starting are reconciled by the dead watcher past
    their deadline (Fly says stopped, so cold) and the pool settles."""
    snapshot = wait_settled(db, fly, timeout=RECONCILE_BOUND + 30)
    reconciled = db.query(
        "SELECT machine_id FROM machine_state_transitions "
        "WHERE from_state = 'starting' AND to_state = 'cold' AND reason = 'dead_watcher_reconcile'")
    assert reconciled, "no starting row was reconciled by the dead watcher"
    assert len(snapshot["rows"]) == 3
