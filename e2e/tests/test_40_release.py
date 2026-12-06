"""DELETE /sessions/{id}: returns only once Fly reports the machine stopped,
within the documented bound; a second DELETE answers already_ended; the
machine goes back to the pool and serves a later session."""

import json
import time

import pytest
from websockets.exceptions import ConnectionClosed

from harness import DESIRED, KEY_A, entered_at, proxy_get, proxy_ws

# README: "in any case within 45 seconds of the session being ended".
RELEASE_LIMIT = 45


def test_delete_returns_after_the_machine_is_stopped(settled, control, db, fly):
    s = control.create_ok(KEY_A, ttl=300)
    machine_id = s["machine_id"]
    assert proxy_get(s["id"], "/").status_code == 200

    began = time.time()
    r = control.release(s["id"])
    returned = time.time()
    assert r.status_code == 200, r.text
    assert r.json() == {"status": "released", "stop_confirmed": True}
    assert returned - began <= RELEASE_LIMIT + 2

    machine = fly.machine(machine_id)
    stopped_at = entered_at(machine, "stopped", after=began)
    assert stopped_at is not None, machine["history"]
    assert began <= stopped_at <= returned, (began, stopped_at, returned)
    assert machine["state"] == "stopped"
    assert machine["cordoned"] is True

    row = db.machine(machine_id)
    assert row["pool"] == "cold" and row["session_id"] is None
    session = db.session(s["id"])
    assert session["status"] == "released" and session["release_reason"] == "user_release"

    r = proxy_get(s["id"], "/")
    assert r.status_code == 410, r.text
    assert "session ended" in r.json()["message"]


def test_second_delete_answers_already_ended(settled, control, db):
    s = control.create_ok(KEY_A, ttl=300)
    assert control.release(s["id"]).status_code == 200
    r = control.release(s["id"])
    assert r.status_code == 200
    assert r.json() == {"status": "already_ended", "session_status": "released"}
    events = [e for e in db.events("session_released") if e["session_id"] == s["id"]]
    assert len(events) == 1


def test_the_machine_returns_to_the_pool_and_is_reused(settled, control, db, fly):
    created_before = {m["id"] for m in fly.machines(include_destroyed=True)}
    first = control.create_ok(KEY_A, ttl=300)
    assert control.release(first["id"]).status_code == 200
    assert db.machine(first["machine_id"])["pool"] == "cold"

    # The whole pool, three sessions at once: the released machine must be
    # one of them, and nothing new was created.
    sessions = [control.create_ok(KEY_A, ttl=300) for _ in range(DESIRED)]
    used = {s["machine_id"] for s in sessions}
    assert first["machine_id"] in used
    assert used == {r["id"] for r in db.machines()}
    assert {m["id"] for m in fly.machines(include_destroyed=True)} == created_before

    # It was uncordoned for its new session, and routes to it.
    again = next(s for s in sessions if s["machine_id"] == first["machine_id"])
    assert fly.machine(first["machine_id"])["cordoned"] is False
    r = proxy_get(again["id"], "/")
    assert r.status_code == 200 and r.json()["machine_id"] == first["machine_id"]
    # The old session's URL still does not reach the machine.
    assert proxy_get(first["id"], "/").status_code == 410

    # A fourth is refused: the pool is fully assigned.
    r = control.create(KEY_A, ttl=300)
    assert r.status_code == 503, r.text


def test_release_cuts_the_sessions_open_websocket(settled, control):
    s = control.create_ok(KEY_A, ttl=300)
    with proxy_ws(s["id"]) as ws:
        assert json.loads(ws.recv(timeout=10))["machine_id"] == s["machine_id"]
        assert control.release(s["id"]).status_code == 200
        # The machine is stopped by the time DELETE answers; its stop severs
        # the connection.
        with pytest.raises(ConnectionClosed):
            ws.send("after release")
            ws.recv(timeout=5)
