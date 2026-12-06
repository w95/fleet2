"""Fake-Fly failures while a session is released and machines are created or
destroyed. DELETE /sessions/{id} still answers 200 released within its bound
(nothing after phase 1 turns the answer into an error), the session is
refused from that instant, and the machine is recovered by the dead watcher.
"""

import json
import time

import pytest
from websockets.exceptions import ConnectionClosed

from conftest import in_flight, wait_settled
from harness import ADMIN, DESIRED, KEY_A, proxy_get, proxy_ws, wait_until

RELEASE_LIMIT = 45
# A stop that never took: the dead watcher resends it 90 seconds after the
# release's claim, and moves the row to cold at the pass after the next
# deadline, 90 seconds later.
STOP_RECOVERY_BOUND = 2 * (90 + 15) + 30


@pytest.fixture
def usable(db):
    """No live session, and a machine a session can take. The machines the
    tests below leave stopping are not usable until the dead watcher
    recovers them, so the pool is not required to be settled."""
    wait_until(lambda: not db.live_sessions()
               and any(r["pool"] in ("cold", "hot") for r in db.machines()),
               60, what="a usable machine")


def released_quickly(control, sid) -> float:
    began = time.time()
    r = control.release(sid)
    took = time.time() - began
    assert r.status_code == 200, r.text
    assert r.json() == {"status": "released"}
    assert took <= RELEASE_LIMIT + 2, took
    return took


def test_a_failed_cordon_still_stops_the_machine(settled, control, db, fly):
    s = control.create_ok(KEY_A, ttl=300)
    fly.fault("cordon", machine_id=s["machine_id"])
    released_quickly(control, s["id"])
    assert db.machine(s["machine_id"])["pool"] == "cold"
    assert fly.state(s["machine_id"]) == "stopped"


def test_failed_reads_during_the_stop_poll_are_not_taken_for_a_stop(settled, control, db, fly):
    s = control.create_ok(KEY_A, ttl=300)
    fly.fault("get", machine_id=s["machine_id"], count=3)
    released_quickly(control, s["id"])
    assert db.machine(s["machine_id"])["pool"] == "cold"
    assert fly.state(s["machine_id"]) == "stopped"


def still_open(ws) -> bool:
    try:
        ws.send("still there?")
        return json.loads(ws.recv(timeout=3)).get("echo") == "still there?"
    except (ConnectionClosed, TimeoutError):
        return False


@pytest.fixture(scope="module")
def failed_stop(request):
    """A session with an open WebSocket, released while Fly's stop answers
    500. What was seen right after the DELETE answered."""
    db, fly, control = (request.getfixturevalue(n) for n in ("db", "fly", "control"))
    wait_until(lambda: not db.live_sessions()
               and any(r["pool"] in ("cold", "hot") for r in db.machines()),
               60, what="a usable machine")
    s = control.create_ok(KEY_A, ttl=300)
    with proxy_ws(s["id"]) as ws:
        json.loads(ws.recv(timeout=10))
        fly.fault("stop", machine_id=s["machine_id"])
        took = released_quickly(control, s["id"])
        fly.clear_faults()
        return {
            "session": s,
            "took": took,
            "session_row": db.session(s["id"]),
            "machine_row": db.machine(s["machine_id"]),
            "on_fly": fly.machine(s["machine_id"]),
            "proxy": proxy_get(s["id"], "/").status_code,
            "ws_open": still_open(ws),
        }


def test_a_failed_stop_answers_released_and_leaves_the_machine_stopping(failed_stop):
    seen = failed_stop
    assert seen["took"] < 10, seen["took"]
    assert seen["session_row"]["status"] == "released"
    assert seen["machine_row"]["pool"] == "stopping"
    assert seen["on_fly"]["state"] == "started" and seen["on_fly"]["cordoned"] is True
    assert seen["proxy"] == 410


@pytest.mark.xfail(strict=True, reason=(
    "F4: a released session's open WebSocket keeps working when Fly's stop "
    "fails: only the stop severs connections, and the dead watcher resends "
    "it 90 s later (machine_flows.stop_claimed; proxy/main.go checks only new "
    "connections)"))
def test_a_released_sessions_websocket_is_cut_even_when_the_stop_fails(failed_stop):
    assert failed_stop["ws_open"] is False


def test_a_hung_stop_answers_within_the_release_bound(usable, control, db, fly):
    s = control.create_ok(KEY_A, ttl=300)
    fly.fault("stop", mode="hang", seconds=50, machine_id=s["machine_id"])
    took = released_quickly(control, s["id"])
    assert took >= 25, took  # it did wait for the stop
    assert db.machine(s["machine_id"])["pool"] == "stopping"
    assert proxy_get(s["id"], "/").status_code == 410


def test_a_failed_create_is_retried(usable, db, fly):
    victim = next(r["id"] for r in db.machines() if r["pool"] in ("cold", "hot"))
    fly.fault("create", count=2)
    fly.vanish(victim)
    wait_until(lambda: db.machine(victim)["pool"] == "destroyed", 30, what="the vanished machine is finalised")

    def replaced():
        rows = db.machines()
        return len(rows) == DESIRED and all(r["pool"] in ("cold", "hot", "stopping") for r in rows)

    # The watcher finalises the vanished machine (one pass), then the
    # replenisher tries once per cycle (every 10 seconds).
    wait_until(replaced, 30 + 3 * 10 + 20, what="the replacement is created after two failed creates")
    assert [c["status"] for c in fly.calls() if c["endpoint"] == "create"][-3:] == [500, 500, 200]


def test_a_failed_destroy_is_retried(usable, control, db, fly):
    # The machines left stopping above are not usable yet; destroy a cold
    # or hot one through the admin API.
    target = wait_until(lambda: next((r for r in db.machines() if r["pool"] in ("cold", "hot")), None),
                        60, what="a cold or hot machine")
    fly.fault("delete", machine_id=target["id"])
    r = control.delete(f"/api/ui/machines/{target['id']}", ADMIN)
    assert r.status_code == 200, r.text
    wait_until(lambda: db.machine(target["id"])["pool"] == "destroying", 15,
               what="the failed delete leaves it destroying")
    assert fly.state(target["id"]) != "destroyed"
    # Requeued by the dead watcher past its deadline, then deleted.
    wait_until(lambda: db.machine(target["id"])["pool"] == "destroyed", 90 + 15 + 20,
               what="destroyed after the retry", interval=2.0)
    # The row is marked destroyed on Fly's 2xx to the delete; the fake
    # finishes destroying 0.2-0.5 s later, so wait for it rather than race it.
    wait_until(lambda: fly.state(target["id"]) == "destroyed", 10,
               what="the fake Fly to finish destroying", interval=0.2)


def test_every_row_recovers(db, fly):
    wait_settled(db, fly, timeout=STOP_RECOVERY_BOUND)
    retried = db.events("machine_stop_retried")
    assert retried, "the dead watcher never resent a stop"
    assert not in_flight(db)
