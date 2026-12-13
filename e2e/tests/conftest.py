"""Fixtures shared by the end-to-end scenarios.

The scenarios run in file order against one long-lived stack. Each test
leaves the pool as it found it: after every test the injected faults are
cleared, the pool configuration is restored, and every live session is
released. Tests that need a quiet pool start with ``settled``.
"""

import pytest

from harness import (
    ADMIN,
    CONTROL,
    CONTROL2,
    DESIRED,
    IN_FLIGHT,
    WARM_MIN,
    Control,
    Db,
    FakeBrowser,
    FakeFly,
    ip_of,
    wait_until,
)
import dockerapi

# Long enough for any in-flight row a test may leave to pass its deadline
# (180 seconds for starting, 90 for the other in-flight states) and be
# reconciled by the dead watcher (one pass every 15 seconds), then warmed
# again by the replenisher (every 10 seconds), its browser booting for a few
# seconds.
SETTLE_SECONDS = 250


@pytest.fixture(scope="session")
def db() -> Db:
    return Db()


@pytest.fixture(scope="session")
def fly() -> FakeFly:
    return FakeFly()


@pytest.fixture(scope="session")
def browser() -> FakeBrowser:
    return FakeBrowser()


@pytest.fixture(scope="session")
def control() -> Control:
    return Control(CONTROL)


@pytest.fixture(scope="session")
def control2() -> Control:
    if ip_of("control2") is None:
        pytest.skip("control2 is not running (compose profile 'lease')")
    return Control(CONTROL2)


@pytest.fixture(scope="session")
def docker():
    if not dockerapi.available():
        pytest.skip("no Docker socket in the runner")
    return dockerapi.Docker()


def pool_snapshot(db: Db, fly: FakeFly) -> dict | None:
    """The pool when it is settled, else None: exactly DESIRED machines, each
    cold (stopped on Fly) or hot (started on Fly), at least WARM_MIN hot,
    nothing in flight, no live session, and Fly holding exactly those
    machines."""
    rows = db.machines()
    if len(rows) != DESIRED or db.live_sessions():
        return None
    if any(r["pool"] not in ("cold", "hot") for r in rows):
        return None
    hot = [r for r in rows if r["pool"] == "hot"]
    if len(hot) < WARM_MIN:
        return None
    on_fly = {m["id"]: m for m in fly.machines()}
    if set(on_fly) != {r["id"] for r in rows}:
        return None
    for r in rows:
        want = "started" if r["pool"] == "hot" else "stopped"
        if on_fly[r["id"]]["state"] != want:
            return None
    return {"rows": rows, "hot": [r["id"] for r in hot],
            "cold": [r["id"] for r in rows if r["pool"] == "cold"], "fly": on_fly}


def wait_settled(db: Db, fly: FakeFly, timeout: float = SETTLE_SECONDS) -> dict:
    return wait_until(lambda: pool_snapshot(db, fly), timeout,
                      what="pool settled (3 machines cold/hot, 1 hot, nothing in flight)",
                      interval=1.0)


@pytest.fixture
def settled(db, fly) -> dict:
    """Wait for a settled pool and return its snapshot."""
    return wait_settled(db, fly)


def any_control() -> Control | None:
    for base in (CONTROL, CONTROL2):
        c = Control(base)
        if ip_of(base.split("//")[1].split(":")[0]) and c.healthy():
            return c
    return None


def release_live_sessions(db: Db) -> None:
    c = any_control()
    if c is None:
        return
    for s in db.live_sessions():
        c.delete(f"/api/ui/sessions/{s['id']}", ADMIN)


@pytest.fixture(autouse=True)
def leave_it_clean(db, fly):
    yield
    fly.clear_faults()
    db.set_pool_config(desired_pool_size=DESIRED, warm_pool_min=WARM_MIN)
    release_live_sessions(db)


def in_flight(db: Db) -> list[dict]:
    return [r for r in db.machines() if r["pool"] in IN_FLIGHT]
