"""GET /ready: the database check every instance answers, and, for the
admin, the worker lease as each instance sees it. (Its answer during a
database stall is in test_92_database_stall.py.)"""

from datetime import datetime, timezone

from harness import ADMIN, CONTROL, CONTROL2, KEY_A, Control, holder_service, ip_of, wait_until

WORKERS = {"ttl_enforcer", "replenisher", "destroy_processor", "dead_watcher"}


def instances() -> dict[str, Control]:
    found = {"control": Control(CONTROL)}
    if ip_of("control2"):
        found["control2"] = Control(CONTROL2)
    return found


def test_ready_answers_200(control):
    r = control.get("/ready")
    assert r.status_code == 200
    assert r.json() == {"status": "ready"}
    assert r.headers.get("x-request-id")


def test_without_the_admin_token_the_body_is_the_basic_one(control):
    for token in (None, KEY_A, "wrong"):
        r = control.get("/ready", token)
        assert (r.status_code, r.json()) == (200, {"status": "ready"})


def test_the_admin_sees_one_lease_and_one_leader(db, settled):
    # ``settled``: a loop reports null until its first cycle has ended, and
    # on a stack just started the replenisher's first cycle, which fills the
    # pool, is still running. This file is the first of its shard in CI.
    def views():
        seen = {name: api.get("/ready", ADMIN).json() for name, api in instances().items()}
        holders = {v["lease"]["holder"] for v in seen.values()}
        leading = [name for name, v in seen.items() if v["leading"]]
        # A renewal between the reads can make them disagree for a moment.
        if len(holders) != 1 or len(leading) != 1:
            return None
        # The pool settles a moment before the cycle that settled it ends.
        cycled = seen[leading[0]]["seconds_since_last_cycle"].values()
        return seen if all(v is not None for v in cycled) else None

    seen = wait_until(views, 30, what="a consistent view of the lease, every loop cycled")
    holder = next(iter(seen.values()))["lease"]["holder"]
    leader = holder_service(holder)
    assert db.lease()["holder"] == holder
    for name, view in seen.items():
        assert view["status"] == "ready"
        assert view["leading"] is (name == leader), (name, view)
        assert view["lease"]["holder_is_this_instance"] is (name == leader), (name, view)
        expires = datetime.fromisoformat(view["lease"]["expires_at"])
        assert expires.tzinfo is not None and expires > datetime.now(timezone.utc)
        cycles = view["seconds_since_last_cycle"]
        assert set(cycles) == WORKERS, cycles
        if name == leader:
            # Every loop has cycled recently here: the slowest runs every 15 s.
            assert all(v is not None and v < 30 for v in cycles.values()), cycles
        else:
            assert all(v is None or v > 0 for v in cycles.values()), cycles
