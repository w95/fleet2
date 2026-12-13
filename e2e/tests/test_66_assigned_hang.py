"""A browser that stops answering while its session is live. Steel's
/v1/health keeps answering and steel_health keeps passing (as under SIGSTOP
on real Fly), so only the dead watcher's readiness looks at assigned
machines see it: three not-ready answers in a row, the first and the third
at least 30 seconds apart, end the session as lost and destroy the machine.
A single bad look, or looks Fly cannot answer, never end one."""

import json
import time
from datetime import timezone

from harness import DESIRED, KEY_A, proxy_get, proxy_ws, wait_until

# The control plane's numbers (backend/app/workers/dead_watcher.py).
WATCHER_PASS = 15
NOT_READY_SPAN_SECONDS = 30
# A look at an assigned machine runs the slower probe: the script waits 10
# seconds for the upgrade, the exec 12 (machine_service.ASSIGNED_*); on a
# hung browser it answers exit 5 after the script's 10 seconds.
HUNG_LOOK = 10
EXEC_TIMEOUT = 12
# From the hang: up to one pass until the first look, two more passes to the
# third, each pass 15 seconds plus its own time (a hung look, about 10),
# then the action; generous.
HANG_BOUND = 3 * (WATCHER_PASS + HUNG_LOOK + 10) + 30
# One pass, its look at the hung browser included, with room.
PASS_BOUND = WATCHER_PASS + HUNG_LOOK + 15


def _epoch(value) -> float:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.timestamp()


def _looks(fly, machine_id: str, since: int) -> list[dict]:
    """The dead watcher's readiness looks (exec calls) at ``machine_id``
    since ``since``, answered. Each sends the slower probe."""
    looks = [c for c in fly.calls(since) if c["endpoint"] == "exec"
             and c["machine_id"] == machine_id and c.get("status") is not None]
    for c in looks:
        assert c["body"]["timeout"] == EXEC_TIMEOUT, c["body"]
        assert "timeout:10000," in c["body"]["command"][2]
    return looks


def _hung_look(call: dict) -> bool:
    """A look that answered after the hung probe's own timeout: not ready."""
    return call["status"] == 200 and call["t_end"] - call["t"] >= HUNG_LOOK - 0.5


def _not_ended_by_the_watcher(db, machine_id: str, began: float) -> None:
    reasons = [t["reason"] for t in db.transitions(machine_id) if _epoch(t["created_at"]) >= began - 1]
    assert "assigned_not_ready" not in reasons, reasons


def test_a_session_whose_browser_hangs_is_ended_as_lost(settled, control, db, fly):
    s = control.create_ok(KEY_A, ttl=600)
    sid, machine_id = s["id"], s["machine_id"]
    with proxy_ws(sid, "/devtools/browser/e2e") as ws:
        assert json.loads(ws.recv(timeout=5))["machine_id"] == machine_id
    since = fly.seq()
    began = time.time()
    fly.chromium(machine_id, "hung")
    assert fly.machine(machine_id)["checks"][0]["status"] == "passing"

    row = wait_until(lambda: (r := db.session(sid))["status"] != "live" and r, HANG_BOUND,
                     what="the session on the hung browser ends", interval=1.0)
    took = time.time() - began

    assert (row["status"], row["release_reason"]) == ("lost", "browser_not_ready")
    looks = _looks(fly, machine_id, since)
    hung = [c for c in looks if _hung_look(c)]
    assert len(hung) >= 3, looks
    # Never on fewer than three answers, nor within 30 seconds of the first.
    assert hung[2]["t_end"] - hung[0]["t_end"] >= NOT_READY_SPAN_SECONDS - 1, hung
    assert took >= NOT_READY_SPAN_SECONDS, took
    moves = [(t["from_state"], t["to_state"], t["reason"]) for t in db.transitions(machine_id)
             if _epoch(t["created_at"]) >= began - 1]
    assert ("assigned", "destroy_queue", "assigned_not_ready") in moves, moves
    assert [e for e in db.events("session_lost") if e["session_id"] == sid]

    # What the customer sees: the session reads lost, the proxy refuses it.
    r = control.session(sid)
    assert r.status_code == 200 and r.json()["status"] == "lost", r.text
    assert proxy_get(sid, "/").status_code == 410

    # Destroyed, not reused, and replaced.
    wait_until(lambda: db.machine(machine_id)["pool"] == "destroyed", 60,
               what="the hung machine is destroyed", interval=1.0)
    # The fake's delete completes a moment after Fly accepts it.
    wait_until(lambda: fly.state(machine_id) == "destroyed", 5, what="destroyed on Fly")
    wait_until(lambda: len([r for r in db.machines() if r["pool"] != "destroyed"]) == DESIRED
               and machine_id not in {m["id"] for m in fly.machines()},
               90, what="the pool is back to its size", interval=1.0)


def test_one_not_ready_look_does_not_end_the_session(settled, control, db, fly):
    """The browser stalls for one look and recovers (a transient stall:
    SIGCONT on real Fly): the session keeps its machine."""
    s = control.create_ok(KEY_A, ttl=600)
    sid, machine_id = s["id"], s["machine_id"]
    since = fly.seq()
    began = time.time()
    fly.chromium(machine_id, "hung")
    try:
        # A look begun before the hang answers ready: only hung ones count.
        wait_until(lambda: [c for c in _looks(fly, machine_id, since) if _hung_look(c)],
                   2 * PASS_BOUND, what="a look at the hung browser", interval=0.3)
    finally:
        fly.chromium(machine_id, "alive")
    after = fly.seq()

    # Three more looks, all ready: more than the threshold's worth of passes.
    wait_until(lambda: len(_looks(fly, machine_id, after)) >= 3, 3 * PASS_BOUND,
               what="three more looks", interval=1.0)
    assert all(c["status"] == 200 and not _hung_look(c) for c in _looks(fly, machine_id, after))
    # Exactly one look saw the browser hung.
    assert len([c for c in _looks(fly, machine_id, since) if _hung_look(c)]) == 1
    assert db.session(sid)["status"] == "live"
    assert db.machine(machine_id)["pool"] == "assigned"
    _not_ended_by_the_watcher(db, machine_id, began)
    with proxy_ws(sid, "/devtools/browser/e2e") as ws:
        assert json.loads(ws.recv(timeout=5))["machine_id"] == machine_id
    assert control.release(sid).status_code == 200


def test_looks_fly_cannot_answer_do_not_end_the_session(settled, control, db, fly):
    """Fly's exec answers 500 for four looks in a row, while the browser is
    in fact hung: unknown answers fail open, so the session lives on; the
    browser then recovers and the looks answer ready."""
    s = control.create_ok(KEY_A, ttl=600)
    sid, machine_id = s["id"], s["machine_id"]
    since = fly.seq()
    began = time.time()
    fly.fault("exec", status=500, count=4, machine_id=machine_id)
    fly.chromium(machine_id, "hung")
    try:
        wait_until(lambda: len([c for c in _looks(fly, machine_id, since) if c["status"] == 500]) >= 4,
                   4 * PASS_BOUND, what="four looks answered 500", interval=0.3)
    finally:
        fly.chromium(machine_id, "alive")
    assert db.session(sid)["status"] == "live"
    after = fly.seq()

    wait_until(lambda: len(_looks(fly, machine_id, after)) >= 2, 2 * PASS_BOUND,
               what="two more looks", interval=1.0)
    assert all(c["status"] == 200 for c in _looks(fly, machine_id, after))
    assert db.session(sid)["status"] == "live"
    assert db.machine(machine_id)["pool"] == "assigned"
    _not_ended_by_the_watcher(db, machine_id, began)
    assert control.release(sid).status_code == 200
