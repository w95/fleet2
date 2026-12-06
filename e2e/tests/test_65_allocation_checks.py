"""What a hot claim knows about its machine: the database says hot; Fly may
say otherwise (a machine whose browser crashed stops: restart policy "no")."""

import pytest

from harness import KEY_A, proxy_get, wait_until


@pytest.mark.xfail(strict=True, reason=(
    "F2: a hot machine Fly reports stopped is handed out: the hot path "
    "claims from the database alone (operations.claim_hot_machine; "
    "pool_manager._assign_hot) and the session is unreachable until the "
    "dead watcher's next pass ends it as lost"))
def test_a_session_is_not_handed_out_on_a_stopped_machine(settled, control, db, fly):
    hot = settled["hot"][0]
    fly.force_state(hot, "stopped")  # stopped on its own, behind our back
    r = control.create(KEY_A, ttl=300)
    try:
        assert r.status_code in (200, 503), r.text
        if r.status_code == 200:
            s = r.json()
            assert s["machine_id"] != hot
            assert proxy_get(s["id"], "/").status_code == 200
    finally:
        # Whatever happened, the dead watcher puts the machine back to cold.
        wait_until(lambda: db.machine(hot)["pool"] == "cold", 45, what="the stopped machine is cold")
