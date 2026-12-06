"""A control-plane instance stopped the way Fly stops it (SIGINT; Docker's
SIGTERM is handled the same) while a DELETE /sessions/{id} is waiting for
its machine to stop: the DELETE completes, the process exits on its own, and
the worker lease is released, so the other instance takes over well before
the lease would have expired."""

import threading
import time

import httpx
import pytest

from conftest import wait_settled
from harness import CONTROL, CONTROL2, KEY_A, Control, holder_service, wait_until

pytestmark = pytest.mark.disruptive

INSTANCES = {"control": CONTROL, "control2": CONTROL2}
SLOW_STOP = 8  # seconds the fake takes to stop the session's machine
# uvicorn drains for up to 60 seconds (app/serve.py); the lifespan shutdown
# after it is bounded too. fly.toml's kill_timeout is 90.
EXIT_BOUND = 70
# The lease is released at shutdown; the other instance tries every 10 s.
HANDOVER_BOUND = 10 + 5
LEASE_SECONDS = 30


def leader(db) -> str | None:
    lease = db.lease()
    return holder_service(lease["holder"]) if lease and lease["valid"] else None


@pytest.fixture
def restore(docker):
    yield
    for service, base in INSTANCES.items():
        if service in docker.containers() and not docker.running(service):
            docker.start(service)
    for service, base in INSTANCES.items():
        if service in docker.containers():
            wait_until(Control(base).healthy, 60, what=f"{service} healthy again")


def release_during_stop(docker, db, fly, browser_api: Control, service: str, stop) -> dict:
    """DELETE a session on ``service`` while its machine takes SLOW_STOP
    seconds to stop, and ``stop`` the container once the DELETE is waiting
    on the machine. What happened, with timings."""
    s = browser_api.create_ok(KEY_A, ttl=300)
    fly.timing(s["machine_id"], stop=[SLOW_STOP, SLOW_STOP])
    seq = fly.seq()
    seen: dict = {"session": s}

    def delete():
        began = time.monotonic()
        try:
            r = httpx.delete(f"{browser_api.base}/sessions/{s['id']}",
                             headers={"Authorization": f"Bearer {KEY_A}"}, timeout=90)
            seen["delete"] = (r.status_code, r.json())
        except httpx.HTTPError as e:
            seen["delete"] = repr(e)
        seen["delete_took"] = time.monotonic() - began

    thread = threading.Thread(target=delete)
    thread.start()
    wait_until(lambda: any(c["endpoint"] == "stop" and c["machine_id"] == s["machine_id"]
                           for c in fly.calls(seq)), 15, what="the DELETE has sent its stop")
    stopped_at = time.monotonic()
    stop()
    thread.join(EXIT_BOUND + 10)
    wait_until(lambda: not docker.state(service)["Running"], EXIT_BOUND, what=f"{service} exits")
    seen["exit_after"] = time.monotonic() - stopped_at
    seen["exit_code"] = docker.state(service)["ExitCode"]
    seen["machine"] = db.machine(s["machine_id"])
    seen["session_row"] = db.session(s["id"])
    fly.timing(s["machine_id"], stop=[])
    return seen


def check_release_completed(seen):
    assert seen["delete"] == (200, {"status": "released", "stop_confirmed": True}), seen["delete"]
    assert seen["delete_took"] >= SLOW_STOP - 1, seen["delete_took"]
    assert seen["session_row"]["status"] == "released"
    assert seen["machine"]["pool"] == "cold", seen["machine"]
    assert seen["exit_after"] <= EXIT_BOUND, seen["exit_after"]


def test_sigint_drains_a_release_and_hands_the_lease_over(control2, docker, db, fly, restore):
    wait_settled(db, fly)
    old = leader(db)
    assert old in INSTANCES
    new = "control2" if old == "control" else "control"
    seen = release_during_stop(docker, db, fly, Control(INSTANCES[old]), old,
                               lambda: docker.kill(old, signal="SIGINT"))
    exited = time.monotonic()
    check_release_completed(seen)
    # uvicorn re-raises the signal once it has shut down: Python then ends
    # with 130 for SIGINT, the usual "stopped by SIGINT" status, after the
    # lifespan shutdown completed (checked below). Not a crash.
    assert seen["exit_code"] in (0, 130), seen["exit_code"]
    # Released at shutdown, so taken at the other's next attempt.
    wait_until(lambda: leader(db) == new, HANDOVER_BOUND, what=f"{new} takes the released lease",
               interval=0.25)
    took = time.monotonic() - exited
    print(f"DELETE {seen['delete_took']:.1f}s, exit {seen['exit_after']:.1f}s after SIGINT, "
          f"exit code {seen['exit_code']}, lease handed over {took:.1f}s after the exit")
    assert took < LEASE_SECONDS / 2, took
    logs = docker.logs(old).split("Shutting down Fleet control plane")[-1]
    assert "Shutdown complete" in logs
    assert "Worker lease released by" in logs


def test_sigterm_drains_a_release_too(control2, docker, db, fly, restore):
    wait_settled(db, fly)
    # The instance that does not lead, so this checks the drain alone.
    service = "control2" if leader(db) == "control" else "control"
    seen = release_during_stop(docker, db, fly, Control(INSTANCES[service]), service,
                               lambda: docker.stop(service, timeout=75))
    check_release_completed(seen)
    assert seen["exit_code"] == 0, seen["exit_code"]
    assert "Shutdown complete" in docker.logs(service).split("Shutting down Fleet control plane")[-1]
