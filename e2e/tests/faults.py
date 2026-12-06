"""Helpers for the fault scenarios."""

import time

from harness import INTERNALS, KEY_A, wait_until

# The replenisher runs a cycle every 10 seconds, with the configuration it
# read at the top of the cycle.
REPLENISHER_CYCLE = 10


def only_cold_machines(control, db, fly, need: int) -> list[str]:
    """Leave no hot machine and keep it so: warm minimum 0 (restored after
    the test by ``leave_it_clean``), then any hot machine is used by a
    session and released, until no machine has been hot or warming for a
    whole replenisher cycle (a cycle that read the old minimum may still
    warm one) and at least ``need`` are cold. Rows a previous scenario left
    in flight may stay so. Returns the cold machines' IDs."""
    db.set_pool_config(warm_pool_min=0)
    warming = {r["id"] for r in db.machines() if r["pool"] == "starting"}
    cold_since = None

    def cold_for_a_cycle():
        nonlocal cold_since
        rows = db.machines()
        hot = [r for r in rows if r["pool"] == "hot"]
        for _ in hot:
            s = control.create_ok(KEY_A, ttl=300)
            assert control.release(s["id"]).status_code == 200
        # A warm-up begun since this started, or a machine on its way back.
        busy = [r for r in rows if r["pool"] in ("starting", "stopping", "provisioning", "assigned")
                and r["id"] not in warming]
        cold = [r["id"] for r in rows if r["pool"] == "cold"]
        if hot or busy or len(cold) < need or db.live_sessions():
            cold_since = None
            return None
        cold_since = cold_since or time.monotonic()
        if time.monotonic() - cold_since < REPLENISHER_CYCLE + 2:
            return None
        return cold

    return wait_until(cold_for_a_cycle, 150, what="every machine cold for a replenisher cycle",
                      interval=1.0)


def leaked(text: str) -> list[str]:
    """The internal details found in an answer meant for an API client."""
    return [s for s in INTERNALS if s and s in text]
