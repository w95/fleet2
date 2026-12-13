"""The browser's boot, as real Fly showed it: Fly reports a machine
``started`` about a second after a start, Steel answers /v1/health (and
``steel_health`` passes) a few seconds later, before it launches Chromium,
and a WebSocket upgrade through Steel works only once Chromium is up (25 to
28 seconds after the boot). The fake Fly models that boot (a few seconds
here; longer per machine through ``timing``) and answers the exec readiness
probe as real Fly did.

* No machine is destroyed as ``health_check_failed`` while it boots: the
  replenisher makes a machine hot only once the readiness probe answers
  READY, and the dead watcher gives a machine a boot grace from Fly's last
  start.
* A session created through a cold start answers a WebSocket at once. With
  the gate removed, or on ``steel_health`` alone, it would get 502: Steel is
  up seconds before the upgrade works.
* A browser that never comes up is never handed out, and the machine is
  replaced."""

import json
import time
from datetime import datetime, timezone

from faults import only_cold_machines
from harness import KEY_A, proxy_ws, wait_until

# The control plane's numbers (backend/app/workers/phases.py, dead_watcher.py).
BROWSER_HEALTH_SECONDS = 60
STARTING_DEADLINE_SECONDS = 150
WATCHER_PASS = 15


def _epoch(value) -> float:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.timestamp()


def _since(db, began: float, reason: str) -> list[dict]:
    return [t for t in db.query(
        "SELECT machine_id, from_state, to_state, reason, created_at FROM machine_state_transitions "
        "WHERE reason = %s ORDER BY id", reason) if _epoch(t["created_at"]) >= began - 1]


def test_no_machine_is_destroyed_as_unhealthy_while_it_boots(settled, control, db, fly):
    """Every cold machine's browser boots for 20 seconds, so at least one
    dead watcher pass (every 15 seconds) falls inside the boot, while Fly
    reads the check critical. A session takes the hot machine; the
    replenisher warms a cold one."""
    began = time.time()
    for machine_id in settled["cold"]:
        fly.timing(machine_id, browser=[20, 20])
    try:
        s = control.create_ok(KEY_A, ttl=300)
        assert s["machine_id"] in settled["hot"]

        def warmed():
            for machine_id in settled["cold"]:
                if db.machine(machine_id)["pool"] == "hot":
                    return machine_id
            return None

        warm = wait_until(warmed, 20 + 30, what="a cold machine warmed", interval=0.5)
        view = fly.machine(warm)
        hot_at = max(_epoch(t["created_at"]) for t in db.transitions(warm)
                     if (t["from_state"], t["to_state"]) == ("starting", "hot"))
        # Hot only once its browser answered: not when Fly said started.
        assert view["browser_ready"] is True
        assert hot_at >= view["ready_at"] - 0.5, (hot_at, view["ready_at"])
        # Hot only once the readiness probe answered READY: the upgrade
        # works FAKEFLY_CDP_UPGRADE_SECONDS (2s) after Chromium is up.
        assert hot_at >= view["ready_at"] + 2 - 0.5, (hot_at, view["ready_at"])
        probes = [c for c in fly.calls() if c["endpoint"] == "exec" and c["machine_id"] == warm]
        assert probes and probes[-1]["status"] == 200
        assert view["checks"][0]["status"] == "passing"
        assert any(e["status"] == "started" for e in view["events"])
        started_at = max(t for t, state in view["history"] if state == "started")
        assert hot_at - started_at >= 19, "made hot before the browser's 20-second boot"

        # Two more passes: the check may still lag; nothing is destroyed.
        time.sleep(2 * WATCHER_PASS + 2)
        assert db.machine(warm)["pool"] == "hot"
        assert db.machine(s["machine_id"])["pool"] == "assigned"
        assert db.session(s["id"])["status"] == "live"
        assert _since(db, began, "health_check_failed") == []
        assert [e for e in db.events("machine_unhealthy") if _epoch(e["created_at"]) >= began - 1] == []
    finally:
        for machine_id in settled["cold"]:
            fly.timing(machine_id, browser=[])


def test_a_cold_start_session_answers_a_websocket_at_once(settled, control, db, fly):
    """The session is answered only once its browser listens, so the client
    can connect the moment POST /sessions returns. The browser boots for 6
    seconds here; the cold start waits for it."""
    cold = only_cold_machines(control, db, fly, need=1)
    for machine_id in cold:
        fly.timing(machine_id, browser=[6, 6])
    try:
        began = time.time()
        s = control.create_ok(KEY_A, ttl=300)
        took = time.time() - began
        assert s["machine_id"] in cold
        with proxy_ws(s["id"], "/devtools/browser/e2e") as ws:
            hello = json.loads(ws.recv(timeout=5))
        assert hello["machine_id"] == s["machine_id"]
        assert took >= 6, f"answered after {took:.1f}s, before the 6-second boot"
        assert fly.machine(s["machine_id"])["browser_ready"] is True
        # The fake Fly still reads the check critical for a moment after the
        # browser answers (FAKEFLY_CHECK_LAG_SECONDS); the session survives
        # the watcher's next pass.
        time.sleep(WATCHER_PASS + 2)
        assert db.session(s["id"])["status"] == "live"
    finally:
        for machine_id in cold:
            fly.timing(machine_id, browser=[])


def test_a_browser_that_never_answers_is_not_handed_out_and_is_replaced(settled, control, db, fly):
    """Every cold machine's Chromium would never come up (Steel answers, so
    steel_health passes): the warm-up after a session takes the hot machine
    gives up on its machine after the readiness budget (60s) and leaves it
    starting; the other cold machines then boot normally. Past the starting
    deadline the dead watcher probes it once, finds it not ready and queues
    it for destroy instead of making it hot; the replenisher replaces it."""
    began = time.time()
    for machine_id in settled["cold"]:
        fly.timing(machine_id, browser="never")
    s = control.create_ok(KEY_A, ttl=300)

    def stuck():
        for machine_id in settled["cold"]:
            if db.machine(machine_id)["pool"] == "starting" and fly.state(machine_id) == "started":
                return machine_id
        return None

    bad = wait_until(stuck, 30, what="a warm-up of a browser that never answers", interval=0.5)
    for machine_id in settled["cold"]:
        if machine_id != bad:
            fly.timing(machine_id, browser=[])

    # Never hot while its browser does not answer, and never given to a
    # session: a second session cold-starts another machine.
    s2 = control.create_ok(KEY_A, ttl=300)
    assert s2["machine_id"] != bad
    assert db.machine(bad)["pool"] == "starting"

    # Past the starting deadline and one more pass: queued for destroy as
    # unhealthy, then destroyed and replaced.
    gone = wait_until(lambda: db.machine(bad)["pool"] == "destroyed",
                      STARTING_DEADLINE_SECONDS + 2 * WATCHER_PASS + 20,
                      what="the machine whose browser never answered is destroyed", interval=1.0)
    assert gone
    # This test's transitions only: the machine was hot in earlier tests.
    since = [t for t in db.transitions(bad) if _epoch(t["created_at"]) >= began - 1]
    reasons = [t["reason"] for t in since]
    assert "start_not_ready" in reasons, reasons
    assert ("starting", "destroy_queue") in [(t["from_state"], t["to_state"]) for t in since], since
    assert "hot" not in [t["to_state"] for t in since], since
    for sid in (s["id"], s2["id"]):
        assert control.release(sid).status_code == 200
    wait_until(lambda: len([r for r in db.machines() if r["pool"] != "destroyed"]) == 3
               and bad not in {m["id"] for m in fly.machines()},
               60, what="the pool is back to its size", interval=1.0)
    assert _since(db, began, "health_check_failed") == []


def test_a_probe_that_runs_out_of_time_counts_as_not_ready(settled, control, db, fly):
    """The exec answers 408 deadline_exceeded twice (the probe ran past its
    5-second timeout: not ready) and 500 once (Fly did not answer: unknown);
    the next probe decides. The cold start still answers, with a working
    WebSocket."""
    cold = only_cold_machines(control, db, fly, need=1)
    since = fly.seq()
    fly.fault("exec", mode="hang", seconds=60, count=2)
    fly.fault("exec", status=500, count=1)
    s = control.create_ok(KEY_A, ttl=300)
    assert s["machine_id"] in cold
    # The cold start's probes, sent before the session was committed: the
    # dead watcher's looks at the machine, now assigned, come after.
    committed = _epoch(db.session(s["id"])["created_at"])
    probes = [c for c in fly.calls(since) if c["endpoint"] == "exec" and c["t"] < committed]
    # Two probes past their timeout (not ready), one Fly could not answer
    # (unknown): the gate polls again after each.
    assert sorted(c["status"] for c in probes[:3]) == [408, 408, 500]
    assert probes[-1]["status"] == 200
    assert all(c["body"]["timeout"] == 5 for c in probes)
    with proxy_ws(s["id"], "/devtools/browser/e2e") as ws:
        assert json.loads(ws.recv(timeout=5))["machine_id"] == s["machine_id"]


def test_a_hot_machine_whose_chromium_has_hung_is_never_handed_out(settled, control, db, fly):
    """Steel's API stays up and steel_health passing, but Chromium is hung
    (as under SIGSTOP on real Fly): the hot claim's readiness probe answers
    exit 5 TIMEOUT on two looks, so the machine is queued for destroy
    (hot_not_ready), the session is served by another machine with a
    working WebSocket, and the hung machine is destroyed and replaced. No
    session ever points at it."""
    began = time.time()
    dead = settled["hot"][0]
    fly.chromium(dead, "hung")
    view = fly.machine(dead)
    assert view["chromium"] == "hung"
    assert view["checks"][0]["status"] == "passing"

    s = control.create_ok(KEY_A, ttl=300)

    assert s["machine_id"] != dead
    with proxy_ws(s["id"], "/devtools/browser/e2e") as ws:
        assert json.loads(ws.recv(timeout=5))["machine_id"] == s["machine_id"]
    reasons = [t["reason"] for t in db.transitions(dead) if _epoch(t["created_at"]) >= began - 1]
    assert "hot_not_ready" in reasons, reasons
    probes = [c for c in fly.calls() if c["endpoint"] == "exec" and c["machine_id"] == dead
              and c["t"] >= began]
    assert len(probes) == 2
    on_dead = [r for r in db.query("SELECT id, created_at FROM sessions WHERE machine_id = %s", dead)
               if _epoch(r["created_at"]) >= began - 1]
    assert on_dead == []
    wait_until(lambda: db.machine(dead)["pool"] == "destroyed", 60,
               what="the hung machine is destroyed", interval=1.0)
    assert control.release(s["id"]).status_code == 200
    wait_until(lambda: len([r for r in db.machines() if r["pool"] != "destroyed"]) == 3,
               60, what="the pool is back to its size", interval=1.0)


def test_a_chromium_relaunched_within_the_second_look_is_handed_out(settled, control, db, fly):
    """A crashed Chromium that Steel relaunches within seconds: the first
    look answers not ready, the second ready, and the session gets the
    machine."""
    hot = settled["hot"][0]
    since = fly.seq()
    fly.chromium(hot, "crashed", seconds=2)

    s = control.create_ok(KEY_A, ttl=300)

    assert s["machine_id"] == hot
    # The hot claim's looks, sent before the session was committed: the dead
    # watcher's own looks at the machine, now assigned, come after.
    committed = _epoch(db.session(s["id"])["created_at"])
    probes = [c for c in fly.calls(since) if c["endpoint"] == "exec" and c["machine_id"] == hot
              and c["t"] < committed]
    assert len(probes) == 2
    with proxy_ws(s["id"], "/devtools/browser/e2e") as ws:
        assert json.loads(ws.recv(timeout=5))["machine_id"] == hot
