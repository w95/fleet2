"""TTL expiry: at expires_at the session is refused everywhere, the TTL
enforcer (every 5 seconds) ends it and frees its machine."""

import time

import pytest

from harness import KEY_A, proxy_get, wait_until

TTL = 60  # the smallest the API accepts

# What the expiry scenario saw, for the documentation check below.
SEEN: dict = {}
ENFORCER_INTERVAL = 5
# A release stops its machine within 45 seconds; ours stop in 1 to 3.
STOP_BOUND = 15


def test_ttl_expiry_ends_the_session_and_frees_its_machine(settled, control, db, fly):
    s = control.create_ok(KEY_A, ttl=TTL)
    sid, machine_id = s["id"], s["machine_id"]
    expires_at = db.session(sid)["expires_at"]
    assert proxy_get(sid, "/").status_code == 200

    # Refused by the proxy from expires_at on (database clock), whether or
    # not the enforcer has run yet.
    def refused():
        r = proxy_get(sid, "/")
        return r if r.status_code == 410 else None

    r = wait_until(refused, TTL + ENFORCER_INTERVAL + 10, what="proxy refuses the expired session")
    assert db.one("SELECT now() AT TIME ZONE 'utc' AS now")["now"] >= expires_at
    assert "session ended" in r.json()["message"]

    # Ended by the enforcer, and its machine stopped and back in the pool.
    def ended():
        row = db.session(sid)
        return row if row["status"] != "live" else None

    row = wait_until(ended, ENFORCER_INTERVAL + 10, what="TTL enforcer ends the session")
    SEEN["row"] = row
    SEEN["api"] = control.session(sid).json()
    assert (row["status"], row["release_reason"]) == ("released", "ttl_expired")
    machine = wait_until(lambda: (m := db.machine(machine_id)) and m["pool"] == "cold" and m,
                         STOP_BOUND, what="the expired session's machine is cold")
    assert machine["session_id"] is None
    assert fly.state(machine_id) == "stopped"

    # Expiry is final.
    r = control.extend(sid, 120)
    assert r.status_code == 400
    r = control.release(sid)
    assert r.json() == {"status": "already_ended", "session_status": "released"}


def test_an_extended_session_outlives_its_first_expiry(settled, control, db):
    s = control.create_ok(KEY_A, ttl=TTL)
    assert control.extend(s["id"], 120).status_code == 200
    first_expiry = time.time() + TTL
    wait_until(lambda: time.time() > first_expiry + ENFORCER_INTERVAL + 2, TTL + 15,
               what="past the original expiry", interval=1.0)
    assert db.session(s["id"])["status"] == "live"
    r = proxy_get(s["id"], "/")
    assert r.status_code == 200 and r.json()["machine_id"] == s["machine_id"]


@pytest.mark.xfail(strict=True, reason=(
    "F8: an expired session is reported 'released' (reason ttl_expired), "
    "where the README documents status 'expired' (schema table; DELETE "
    "example 'session_status': 'expired'); nothing writes 'expired' "
    "(ttl_enforcer.run_once -> PoolManager.begin_release)"))
def test_an_expired_session_reports_status_expired():
    if not SEEN:
        pytest.skip("the expiry scenario did not run")
    assert SEEN["api"]["status"] == "expired", SEEN["api"]
