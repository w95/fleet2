"""Pool stop and resume (admin API): stop ends every live session, queues
every machine for the destroy processor and refuses allocation; resume lets
the replenisher rebuild the pool."""

import time

from conftest import wait_settled
from harness import ADMIN, DESIRED, KEY_A, proxy_get, wait_until


def test_pool_stop_and_resume(settled, control, db, fly):
    s = control.create_ok(KEY_A, ttl=300)
    r = control.post("/api/ui/pool/stop", ADMIN)
    assert r.status_code == 200, r.text
    assert r.json() == {"status": "paused", "sessions_ended": 1, "machines_queued": DESIRED}

    session = db.session(s["id"])
    assert (session["status"], session["release_reason"]) == ("released", "pool_stopped")
    assert proxy_get(s["id"], "/").status_code == 410
    assert db.pool_config()["paused"] is True
    assert control.get("/pool/status", KEY_A).json()["paused"] is True

    r = control.create(KEY_A, ttl=300)
    assert r.status_code == 503, r.text
    assert r.json()["code"] == "pool_paused"
    assert "paused" in r.json()["detail"]

    # The destroy processor deletes them, about one a second.
    wait_until(lambda: not fly.machines() and not db.machines(), 30,
               what="every machine destroyed on Fly and in the database")
    for m in fly.machines(include_destroyed=True):
        if m["id"] in {row["id"] for row in settled["rows"]}:
            assert m["state"] == "destroyed"

    # Nothing is created while paused: two replenisher cycles.
    seq = fly.seq()
    paused_until = time.time() + 22
    wait_until(lambda: time.time() > paused_until, 30, what="two replenisher cycles", interval=1.0)
    assert [c for c in fly.calls(seq) if c["endpoint"] == "create"] == []

    r = control.post("/api/ui/pool/start", ADMIN)
    assert r.status_code == 200 and r.json() == {"status": "resumed"}
    snapshot = wait_settled(db, fly, timeout=60)
    assert not {r["id"] for r in snapshot["rows"]} & {r["id"] for r in settled["rows"]}

    s = control.create_ok(KEY_A, ttl=300)
    assert proxy_get(s["id"], "/").json()["machine_id"] == s["machine_id"]
