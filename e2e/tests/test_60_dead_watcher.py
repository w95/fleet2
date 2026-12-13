"""The dead watcher (a pass every 15 seconds) reconciles the database with
Fly: a machine deleted behind the control plane's back ends its session as
lost and its row is finalised; a destroyed or unhealthy one is replaced; a
started machine the database calls cold is stopped; an orphan is adopted
and destroyed."""

from harness import DESIRED, KEY_A, proxy_get, wait_until

# One pass every 15 seconds, reads by ID bounded at 10 seconds each.
WATCHER_BOUND = 15 + 10 + 5

# A critical health check on a hot or assigned machine counts only once the
# machine has been in that state this long (dead_watcher.BOOT_GRACE_SECONDS).
BOOT_GRACE = 105


def test_a_machine_deleted_behind_our_back_ends_its_session_as_lost(settled, control, db, fly):
    s = control.create_ok(KEY_A, ttl=300)
    sid, machine_id = s["id"], s["machine_id"]
    fly.vanish(machine_id)
    assert fly.api("GET", f"/machines/{machine_id}").status_code == 404

    row = wait_until(lambda: (r := db.session(sid))["status"] != "live" and r,
                     WATCHER_BOUND, what="the session ends")
    assert (row["status"], row["release_reason"]) == ("lost", "machine_disappeared")
    machine = db.machine(machine_id)
    assert machine["pool"] == "destroyed" and machine["session_id"] is None
    assert machine["destroyed_at"] is not None and machine["cost_cents"] is not None
    assert [e for e in db.events("session_lost") if e["session_id"] == sid]

    assert proxy_get(sid, "/").status_code == 410
    # The replenisher replaces it.
    wait_until(lambda: len(db.machines()) == DESIRED and len(fly.machines()) == DESIRED,
               30, what="the pool is back to its size")


def test_a_machine_reported_destroyed_is_finalised(settled, db, fly):
    machine_id = settled["cold"][0]
    fly.vanish(machine_id, as_destroyed=True)
    wait_until(lambda: db.machine(machine_id)["pool"] == "destroyed",
               WATCHER_BOUND, what="the cold machine is finalised")
    reasons = [t["reason"] for t in db.transitions(machine_id)]
    assert reasons[-1] == "destroyed_on_fly", reasons
    wait_until(lambda: len(db.machines()) == DESIRED, 30, what="replaced")


def test_an_unhealthy_hot_machine_is_destroyed_and_replaced(settled, db, fly):
    machine_id = settled["hot"][0]
    fly.set_health(machine_id, "critical")
    # The machine may have become hot just now: its boot grace comes first.
    wait_until(lambda: db.machine(machine_id)["pool"] == "destroyed", BOOT_GRACE + WATCHER_BOUND + 10,
               what="the unhealthy machine is queued and destroyed")
    reasons = [t["reason"] for t in db.transitions(machine_id)]
    assert "health_check_failed" in reasons, reasons
    wait_until(lambda: fly.state(machine_id) == "destroyed", 5, what="destroyed on Fly")
    wait_until(lambda: len(db.machines()) == DESIRED, 30, what="replaced")


def test_a_cold_machine_running_on_fly_is_stopped(settled, db, fly):
    machine_id = settled["cold"][0]
    fly.force_state(machine_id, "started")  # billing leak
    wait_until(lambda: fly.state(machine_id) == "stopped", WATCHER_BOUND + 5,
               what="the dead watcher stops it")
    assert db.machine(machine_id)["pool"] in ("stopping", "cold")
    assert [e for e in db.events("billing_leak_stopped") if e["machine_id"] == machine_id]


def test_an_orphan_is_adopted_and_destroyed(settled, db, fly):
    orphan = fly.plant(name="browser-orphan01", state="started", age_seconds=300)
    # Not ours by name: left alone.
    stranger = fly.plant(name="someone-else", state="started", age_seconds=300)
    try:
        wait_until(lambda: fly.state(orphan["id"]) == "destroyed", WATCHER_BOUND + 10,
                   what="the orphan is destroyed")
        row = db.machine(orphan["id"])
        assert row["pool"] == "destroyed"
        assert [e for e in db.events("orphan_adopted") if e["machine_id"] == orphan["id"]]
        assert fly.state(stranger["id"]) == "started"
        assert db.machine(stranger["id"]) is None
    finally:
        fly.vanish(stranger["id"])
