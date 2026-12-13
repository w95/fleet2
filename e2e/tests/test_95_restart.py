"""A control-plane instance killed in the middle of its work: a worker's
warm-up waiting on a start, and a release waiting for its machine to stop.
The rows left in flight are recovered by the dead watcher (whichever
instance leads next) once their deadline has passed (90 seconds for
stopping, 180 for starting)."""

import threading
import time

import pytest

from conftest import in_flight, wait_settled
from harness import CONTROL, CONTROL2, KEY_A, Control, holder_service, ip_of, wait_until

pytestmark = pytest.mark.disruptive

# Lease expiry and takeover (about 45 seconds) overlap the 180-second
# deadline of the starting row; then one dead-watcher pass, the stop, and the
# next warm-up (its browser booting for a few seconds).
RECOVERY_BOUND = 180 + 15 + 15 + 30


def test_rows_in_flight_are_recovered_after_a_crash(settled, docker, db, fly):
    lease = db.lease()
    victim = holder_service(lease["holder"]) if lease and lease["valid"] else "control"
    victim_api = Control(CONTROL if victim == "control" else CONTROL2)

    # A release waiting on a slow stop, on the instance about to die.
    s = victim_api.create_ok(KEY_A, ttl=300)
    fly.timing(s["machine_id"], stop=[60, 60])
    # The session took the hot machine, so the leader's replenisher warms a
    # cold one; its start hangs.
    fly.fault("start", mode="hang", seconds=100)
    release = threading.Thread(target=lambda: _quietly(victim_api.release, s["id"]), daemon=True)
    release.start()

    def both_in_flight():
        stopping = db.machine(s["machine_id"])["pool"] == "stopping" and fly.state(s["machine_id"]) == "stopping"
        hanging = [c for c in fly.calls() if c["endpoint"] == "start" and c["fault"] == "hang" and c["status"] is None]
        return stopping and hanging and hanging[-1]["client"] == ip_of(victim) and hanging[-1]["machine_id"]

    warming = wait_until(both_in_flight, 40, what="a stop and a warm-up in flight on the leader")
    assert db.machine(warming)["pool"] == "starting"

    killed_at = time.time()
    docker.kill(victim)
    docker.start(victim)
    wait_until(victim_api.healthy, 60, what=f"{victim} back up")

    # Both rows stay in flight until their deadline: nobody else acts sooner.
    assert db.machine(s["machine_id"])["pool"] == "stopping"
    assert db.machine(warming)["pool"] == "starting"
    assert db.session(s["id"])["status"] == "released"

    snapshot = wait_settled(db, fly, timeout=RECOVERY_BOUND)
    assert time.time() - killed_at <= RECOVERY_BOUND
    assert not in_flight(db)
    reasons = {(t["from_state"], t["to_state"], t["reason"])
               for m in (s["machine_id"], warming) for t in db.transitions(m)}
    assert ("stopping", "cold", "dead_watcher_reconcile") in reasons, reasons
    assert ("starting", "cold", "dead_watcher_reconcile") in reasons, reasons
    assert {s["machine_id"], warming} <= {r["id"] for r in snapshot["rows"]}
    fly.timing(s["machine_id"], stop=[])


def _quietly(call, *args):
    try:
        call(*args)
    except Exception:  # the instance serving it is killed
        pass
