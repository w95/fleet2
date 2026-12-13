"""Requests at the same time, on both instances when there are two: the pool
is never handed out twice, a session released twice at once is stopped once,
and pool stop racing allocations leaves nothing live."""

import json
from concurrent.futures import ThreadPoolExecutor

from conftest import wait_settled
from faults import leaked
from harness import ADMIN, CONTROL, CONTROL2, DESIRED, KEY_A, Control, ip_of, proxy_get, wait_until


def instances() -> list[Control]:
    return [Control(CONTROL)] + ([Control(CONTROL2)] if ip_of("control2") else [])


def at_once(calls):
    with ThreadPoolExecutor(len(calls)) as pool:
        return list(pool.map(lambda call: call(), calls))


def test_one_more_request_than_machines(settled, db):
    apis = instances()
    answers = at_once([lambda i=i: apis[i % len(apis)].create(KEY_A, ttl=300) for i in range(DESIRED + 1)])
    codes = sorted(r.status_code for r in answers)
    assert codes == [200] * DESIRED + [503], [(r.status_code, r.text[:200]) for r in answers]
    sessions = [r.json() for r in answers if r.status_code == 200]
    assert len({s["machine_id"] for s in sessions}) == DESIRED
    for s in sessions:
        assert proxy_get(s["id"], "/").json()["machine_id"] == s["machine_id"]
    refused = next(r for r in answers if r.status_code == 503)
    assert leaked(refused.text) == [], refused.text


def test_a_session_released_twice_at_once_is_stopped_once(settled, db, fly):
    apis = instances()
    s = apis[0].create_ok(KEY_A, ttl=300)
    seq = fly.seq()
    answers = at_once([lambda a=a: a.release(s["id"]) for a in apis * 2])
    bodies = sorted(json.dumps(r.json(), sort_keys=True) for r in answers)
    assert all(r.status_code == 200 for r in answers), bodies
    assert sum(r.json()["status"] == "released" for r in answers) == 1, bodies
    stops = [c for c in fly.calls(seq) if c["endpoint"] == "stop" and c["machine_id"] == s["machine_id"]]
    assert len(stops) == 1
    assert len([e for e in db.events("session_released") if e["session_id"] == s["id"]]) == 1
    assert db.machine(s["machine_id"])["pool"] == "cold"


def test_pool_stop_racing_allocations_leaves_nothing_live(settled, control, db, fly):
    apis = instances()
    creates = [lambda i=i: apis[i % len(apis)].create(KEY_A, ttl=300) for i in range(DESIRED)]
    stop = [lambda: control.post("/api/ui/pool/stop", ADMIN)]
    try:
        answers = at_once(creates + stop)
        assert answers[-1].status_code == 200, answers[-1].text
        for r in answers[:-1]:
            assert r.status_code in (200, 502, 503), (r.status_code, r.text)
            assert leaked(r.text) == [], r.text
        assert db.live_sessions() == []
        wait_until(lambda: not fly.machines() and not db.machines(), 60,
                   what="every machine destroyed")
    finally:
        assert control.post("/api/ui/pool/start", ADMIN).status_code == 200
    wait_settled(db, fly, timeout=100)
