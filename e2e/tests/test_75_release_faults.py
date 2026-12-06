"""Fake-Fly failures while a session is released and machines are created or
destroyed. DELETE /sessions/{id} retries a failed or unconfirmed stop within
its bound and still answers 200 released within it (nothing after phase 1
turns the answer into an error), saying whether the stop was confirmed; the
session is refused from that instant, an open WebSocket to it is closed by
the proxy's re-check even when the stop never takes, and the machine is
recovered by the dead watcher.
"""

import json
import threading
import time

import pytest

from websockets.exceptions import ConnectionClosed

from conftest import in_flight, wait_settled
from harness import ADMIN, DESIRED, KEY_A, proxy_get, proxy_ws, wait_until

RELEASE_LIMIT = 45
# PROXY_SESSION_RECHECK_INTERVAL in docker-compose.yml.
RECHECK_INTERVAL = 3
# A close may take this much beyond one interval: the resolve itself, and
# the release's phase 1 commit after the DELETE was sent.
RECHECK_SLACK = 2
# Every stop for the machine fails while the release runs.
ALWAYS = 1000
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


def released_in_bound(control, sid, *, confirmed: bool) -> float:
    """DELETE answers 200 released within the release bound, saying whether
    the stop was confirmed. Returns how long it took."""
    began = time.time()
    r = control.release(sid)
    took = time.time() - began
    assert r.status_code == 200, r.text
    assert r.json() == {"status": "released", "stop_confirmed": confirmed}
    assert took <= RELEASE_LIMIT + 2, took
    return took


def stop_statuses(fly, machine_id: str, since: int) -> list[int]:
    """The statuses of the stops sent to ``machine_id`` after ``since``
    (``fly.seq()``): a machine is reused, so earlier sessions' stops are
    not counted. None for a call still hanging."""
    return [c["status"] for c in fly.calls(since)
            if c["endpoint"] == "stop" and c["machine_id"] == machine_id]


def test_a_failed_cordon_still_stops_the_machine(settled, control, db, fly):
    s = control.create_ok(KEY_A, ttl=300)
    fly.fault("cordon", machine_id=s["machine_id"])
    released_in_bound(control, s["id"], confirmed=True)
    assert db.machine(s["machine_id"])["pool"] == "cold"
    assert fly.state(s["machine_id"]) == "stopped"


def test_failed_reads_during_the_stop_poll_are_not_taken_for_a_stop(settled, control, db, fly):
    s = control.create_ok(KEY_A, ttl=300)
    fly.fault("get", machine_id=s["machine_id"], count=3)
    released_in_bound(control, s["id"], confirmed=True)
    assert db.machine(s["machine_id"])["pool"] == "cold"
    assert fly.state(s["machine_id"]) == "stopped"


def test_a_stop_that_fails_once_is_retried_and_confirmed(settled, control, db, fly):
    s = control.create_ok(KEY_A, ttl=300)
    with proxy_ws(s["id"]) as ws:
        json.loads(ws.recv(timeout=10))
        since = fly.seq()
        fly.fault("stop", machine_id=s["machine_id"])
        took = released_in_bound(control, s["id"], confirmed=True)
        # Closed by the stop itself, before DELETE answered.
        assert not still_open(ws)
    assert took < 15, took
    assert stop_statuses(fly, s["machine_id"], since) == [500, 200]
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
    """A session with an open WebSocket, released while every stop of its
    machine answers 500. The DELETE runs in a thread; meanwhile the
    WebSocket is watched until it closes. What was seen."""
    db, fly, control = (request.getfixturevalue(n) for n in ("db", "fly", "control"))
    wait_until(lambda: not db.live_sessions()
               and any(r["pool"] in ("cold", "hot") for r in db.machines()),
               60, what="a usable machine")
    s = control.create_ok(KEY_A, ttl=300)
    seen: dict = {"session": s}
    with proxy_ws(s["id"]) as ws:
        json.loads(ws.recv(timeout=10))
        since = fly.seq()
        fly.fault("stop", machine_id=s["machine_id"], count=ALWAYS)

        def delete():
            began = time.time()
            r = control.release(s["id"])
            seen["delete"] = (r.status_code, r.json())
            seen["took"] = time.time() - began

        thread = threading.Thread(target=delete)
        began = time.time()
        thread.start()
        try:
            # Echoes until the proxy's re-check closes it.
            while time.time() - began < RELEASE_LIMIT and still_open(ws):
                time.sleep(0.2)
            seen["ws_closed_after"] = time.time() - began
            seen["ws_open_after_close"] = still_open(ws)
            thread.join(RELEASE_LIMIT + 15)
        finally:
            fly.clear_faults()
    seen["session_row"] = db.session(s["id"])
    seen["machine_row"] = db.machine(s["machine_id"])
    seen["on_fly"] = fly.machine(s["machine_id"])
    seen["proxy"] = proxy_get(s["id"], "/").status_code
    seen["stops"] = stop_statuses(fly, s["machine_id"], since)
    return seen


def test_a_stop_that_keeps_failing_is_retried_until_the_bound(failed_stop):
    seen = failed_stop
    assert seen["delete"] == (200, {"status": "released", "stop_confirmed": False}), seen["delete"]
    # It kept trying for the whole bound, and answered within it.
    assert RELEASE_LIMIT - 10 <= seen["took"] <= RELEASE_LIMIT + 2, seen["took"]
    assert len(seen["stops"]) >= 5 and set(seen["stops"]) == {500}, seen["stops"]
    assert seen["session_row"]["status"] == "released"
    assert seen["machine_row"]["pool"] == "stopping"
    assert seen["on_fly"]["state"] == "started" and seen["on_fly"]["cordoned"] is True
    assert seen["proxy"] == 410


def test_a_released_sessions_websocket_is_cut_even_when_the_stop_fails(failed_stop):
    """The machine never stopped, so only the proxy's re-check can close it:
    within one re-check interval of the release."""
    seen = failed_stop
    assert seen["ws_closed_after"] <= RECHECK_INTERVAL + RECHECK_SLACK, seen["ws_closed_after"]
    assert seen["ws_open_after_close"] is False


def test_a_hung_stop_answers_within_the_release_bound(usable, control, db, fly):
    s = control.create_ok(KEY_A, ttl=300)
    since = fly.seq()
    # Every attempt hangs: each is cut off and another sent, until the bound.
    fly.fault("stop", mode="hang", seconds=50, machine_id=s["machine_id"], count=ALWAYS)
    try:
        took = released_in_bound(control, s["id"], confirmed=False)
    finally:
        fly.clear_faults()
    assert took >= RELEASE_LIMIT - 10, took  # it did wait for the stop
    assert len(stop_statuses(fly, s["machine_id"], since)) >= 2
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
