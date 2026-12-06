"""What a hot claim knows about its machine: the database says hot; Fly may
say otherwise (a machine whose browser crashed stops: restart policy "no")."""

from harness import KEY_A, proxy_get, wait_until


def test_a_session_is_not_handed_out_on_a_stopped_machine(settled, control, db, fly):
    """F2, fixed: the hot claim reads the machine from Fly once before it
    hands it out, finds it stopped, moves it to cold and goes on to the
    next machine (here a cold start)."""
    hot = settled["hot"][0]
    since = db.one("SELECT now() AT TIME ZONE 'utc' AS t")["t"]
    fly.force_state(hot, "stopped")  # stopped on its own, behind our back
    seq = fly.seq()
    r = control.create(KEY_A, ttl=300)
    try:
        assert r.status_code in (200, 503), r.text
        if r.status_code == 200:
            s = r.json()
            assert proxy_get(s["id"], "/").status_code == 200
            if s["machine_id"] == hot:
                # Only by a cold start of the machine once it was cold.
                assert any(c["endpoint"] == "start" and c["machine_id"] == hot
                           for c in fly.calls(seq))
        # The hot claim read the machine and moved it to cold itself (unless
        # the dead watcher, which also reads it, happened to get there first).
        assert any(c["endpoint"] == "get" and c["machine_id"] == hot for c in fly.calls(seq))
        moved = [(m["from_state"], m["to_state"], m["reason"])
                 for m in db.transitions(hot) if m["created_at"] >= since]
        assert ("starting", "cold", "hot_check_stopped") in moved or (
            "hot", "cold", "dead_watcher_reconcile") in moved, moved
    finally:
        # The hot claim moved it to cold itself; the dead watcher would too.
        wait_until(lambda: db.machine(hot)["pool"] in ("cold", "assigned"), 45,
                   what="the stopped machine is cold")
