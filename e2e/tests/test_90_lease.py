"""The worker lease, with two control-plane instances on one database:
exactly one leads, only its workers call Fly, a stopped or crashed leader is
replaced within about 30 seconds, and the API answers on both instances
throughout."""

import time

import pytest

from conftest import wait_settled
from harness import (
    CONTROL,
    CONTROL2,
    DESIRED,
    KEY_A,
    Control,
    holder_service,
    ip_of,
    proxy_get,
    wait_until,
)

pytestmark = [pytest.mark.lease, pytest.mark.disruptive]

INSTANCES = {"control": CONTROL, "control2": CONTROL2}
# The lease lasts 30 seconds; a healthy peer tries every 10.
TAKEOVER_AFTER_CRASH = 30 + 10 + 5
# A clean shutdown releases the lease: the peer takes it at its next try.
TAKEOVER_AFTER_STOP = 10 + 5 + 5


def leader(db) -> str | None:
    lease = db.lease()
    return holder_service(lease["holder"]) if lease and lease["valid"] else None


def other(service: str) -> str:
    return "control2" if service == "control" else "control"


def fly_callers(fly, since: int) -> set[str]:
    return {c["client"] for c in fly.calls(since)}


def watch_calls(fly, seconds: float) -> list[dict]:
    """Every Fly call made over the next ``seconds`` (at least one dead
    watcher pass: it lists the machines every 15 seconds)."""
    seq = fly.seq()
    until = time.time() + seconds
    wait_until(lambda: time.time() > until, seconds + 5, what="watching Fly calls", interval=1.0)
    return fly.calls(seq)


@pytest.fixture
def both_running(docker, control2, db, fly):
    for service in INSTANCES:
        if not docker.running(service):
            docker.start(service)
    for base in INSTANCES.values():
        wait_until(Control(base).healthy, 60, what=f"{base} healthy")
    yield
    for service in INSTANCES:
        if not docker.running(service):
            docker.start(service)
    for base in INSTANCES.values():
        wait_until(Control(base).healthy, 60, what=f"{base} healthy again")


def test_exactly_one_instance_holds_the_lease(both_running, db):
    rows = db.query("SELECT * FROM worker_leases")
    assert len(rows) == 1 and rows[0]["name"] == "workers"
    assert leader(db) in INSTANCES


def test_only_the_leaders_workers_call_fly(both_running, settled, db, fly):
    led_by = leader(db)
    # Give the workers something to do: a machine to replace.
    fly.vanish(settled["cold"][0])
    calls = watch_calls(fly, 35)
    assert {c["endpoint"] for c in calls} >= {"list", "create"}, {c["endpoint"] for c in calls}
    assert leader(db) == led_by
    assert fly_callers(fly, calls[0]["seq"] - 1) == {ip_of(led_by)}, (led_by, ip_of("control"), ip_of("control2"))
    wait_settled(db, fly)


def test_the_api_answers_on_both_instances(both_running, settled, db):
    one, two = Control(CONTROL), Control(CONTROL2)
    s = two.create_ok(KEY_A, ttl=300)
    assert one.session(s["id"]).json()["status"] == "live"
    assert one.resolve(s["id"]).json()["machine_id"] == s["machine_id"]
    assert two.resolve(s["id"]).json()["machine_id"] == s["machine_id"]
    assert proxy_get(s["id"], "/").json()["machine_id"] == s["machine_id"]
    assert one.extend(s["id"], 60).status_code == 200
    r = two.release(s["id"])
    assert r.status_code == 200 and r.json() == {"status": "released", "stop_confirmed": True}
    assert one.release(s["id"]).json()["status"] == "already_ended"


def test_stopping_the_leader_hands_the_lease_over(both_running, settled, docker, db, fly):
    old = leader(db)
    new = other(old)
    stopped_at = time.time()
    docker.stop(old)
    wait_until(lambda: leader(db) == new, TAKEOVER_AFTER_STOP, what=f"{new} takes the lease")
    took = time.time() - stopped_at
    # The survivor answers the API and its workers do the work: replace a
    # machine deleted behind our back.
    survivor = Control(INSTANCES[new])
    seq = fly.seq()
    fly.vanish(settled["cold"][0])
    wait_until(lambda: len(db.machines()) == DESIRED and
               any(c["endpoint"] == "create" for c in fly.calls(seq)), 60,
               what="the new leader replaces the machine")
    assert fly_callers(fly, seq) == {ip_of(new)}
    s = survivor.create_ok(KEY_A, ttl=300)
    assert Control(INSTANCES[new]).resolve(s["id"]).json()["machine_id"] == s["machine_id"]
    if new == "control":  # the proxy's BACKEND_URL is control
        assert proxy_get(s["id"], "/").json()["machine_id"] == s["machine_id"]
    assert took <= TAKEOVER_AFTER_STOP

    # The old leader comes back and does not take the lease back.
    docker.start(old)
    wait_until(Control(INSTANCES[old]).healthy, 60, what=f"{old} healthy")
    seq = fly.seq()
    calls = watch_calls(fly, 20)
    assert leader(db) == new
    assert fly_callers(fly, seq) <= {ip_of(new)}, calls


def test_a_crashed_leader_is_replaced_within_the_lease(both_running, settled, docker, db):
    old = leader(db)
    new = other(old)
    killed_at = time.time()
    docker.kill(old)
    wait_until(lambda: leader(db) == new, TAKEOVER_AFTER_CRASH, what=f"{new} takes the expired lease")
    assert time.time() - killed_at <= TAKEOVER_AFTER_CRASH
    docker.start(old)
