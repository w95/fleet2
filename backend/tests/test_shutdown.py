"""Shutdown on deploy: requests in flight finish before Fly kills the process.

Fly sends SIGINT, waits ``kill_timeout`` (fly.toml), then kills. The server
must drain requests in flight, including a synchronous release, and then run
the lifespan shutdown, all inside that window."""

import asyncio
import logging
import os
import pathlib
import signal
import socket
import subprocess
import sys
import textwrap
import threading
import time
import tomllib

import httpx
import pytest

from app.db import engine as db_engine
from app.db import operations
from app.main import CREATION_CLEANUP_SECONDS, WORKER_JOIN_SECONDS, cancel_and_join
from app.serve import GRACEFUL_SHUTDOWN_SECONDS, build_config
from app.services.machine_flows import RELEASE_LIMIT_SECONDS
from app.workers import leader

ROOT = pathlib.Path(__file__).resolve().parents[2]
BACKEND = ROOT / "backend"


def _seconds(pg_interval: str) -> float:
    assert pg_interval.endswith("s"), pg_interval
    return float(pg_interval[:-1])


def test_graceful_shutdown_outlasts_a_synchronous_release():
    # A release first waits for its lock, then up to the release limit.
    longest_release = _seconds(operations.LOCK_TIMEOUT) + RELEASE_LIMIT_SECONDS
    assert GRACEFUL_SHUTDOWN_SECONDS >= longest_release + 5
    assert build_config().timeout_graceful_shutdown == GRACEFUL_SHUTDOWN_SECONDS


def test_kill_timeout_covers_the_whole_shutdown():
    config = tomllib.loads((ROOT / "fly.toml").read_text())
    kill_timeout = config["kill_timeout"]
    lifespan_shutdown = (
        # The workers' join and the wait for creation clean-ups run together.
        max(WORKER_JOIN_SECONDS, CREATION_CLEANUP_SECONDS)
        + leader.RELEASE_CALL_SECONDS
        + leader.SHUTDOWN_CLOSE_WAIT_SECONDS
        + db_engine.DISPOSE_SECONDS
        + db_engine.DISPOSE_GRACE_SECONDS
    )
    assert kill_timeout >= GRACEFUL_SHUTDOWN_SECONDS + lifespan_shutdown + 5
    assert kill_timeout <= 300  # Fly's maximum


async def test_cancel_and_join_does_not_wait_for_a_worker_that_ignores_cancellation(caplog):
    release = asyncio.Event()

    async def stubborn():
        while not release.is_set():
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                continue  # as a close shielded from cancellation would

    async def polite():
        await asyncio.sleep(10)

    stuck = asyncio.create_task(stubborn(), name="stubborn")
    fine = asyncio.create_task(polite(), name="polite")
    await asyncio.sleep(0)  # both are now running, as workers are at shutdown
    started = time.monotonic()
    with caplog.at_level(logging.WARNING):
        await cancel_and_join([stuck, fine], timeout=0.2)
    assert time.monotonic() - started < 1
    assert fine.cancelled()
    assert not stuck.done()
    assert "Worker stubborn did not stop" in caplog.text
    release.set()
    stuck.cancel()
    await asyncio.gather(stuck, return_exceptions=True)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _start_server(tmp_path, port: int, request_seconds: float, graceful: float | None = None):
    """Run the real server, built by build_config, on a tiny app whose only
    route marks a file when a request arrives and answers after
    ``request_seconds``."""
    marker = tmp_path / "arrived"
    (tmp_path / "slowapp.py").write_text(
        textwrap.dedent(
            f"""
            import asyncio, pathlib

            async def app(scope, receive, send):
                if scope["type"] != "http":
                    return
                pathlib.Path({str(marker)!r}).touch()
                await asyncio.sleep({request_seconds})
                await send({{"type": "http.response.start", "status": 200, "headers": []}})
                await send({{"type": "http.response.body", "body": b"finished"}})
            """
        )
    )
    override = f"app.serve.GRACEFUL_SHUTDOWN_SECONDS = {graceful}" if graceful else ""
    code = textwrap.dedent(
        f"""
        import uvicorn
        import app.serve
        {override}
        from app.serve import build_config, dual_stack_socket
        uvicorn.Server(build_config("slowapp:app")).run(sockets=[dual_stack_socket({port})])
        """
    )
    env = {**os.environ, "PYTHONPATH": f"{tmp_path}{os.pathsep}{BACKEND}"}
    proc = subprocess.Popen([sys.executable, "-c", code], env=env, cwd=BACKEND)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return proc, marker
        except OSError:
            time.sleep(0.1)
    proc.kill()
    raise AssertionError("server did not start")


def _request_in_background(port: int) -> tuple[threading.Thread, dict]:
    result: dict = {}

    def call():
        try:
            with httpx.Client(timeout=30) as client:
                result["response"] = client.get(f"http://127.0.0.1:{port}/")
        except httpx.HTTPError as e:
            result["error"] = e

    thread = threading.Thread(target=call)
    thread.start()
    return thread, result


def _wait_for(path: pathlib.Path, seconds: float = 10) -> None:
    deadline = time.monotonic() + seconds
    while not path.exists():
        assert time.monotonic() < deadline, "the request never reached the app"
        time.sleep(0.02)


def test_sigint_lets_a_request_in_flight_finish(tmp_path):
    """Stopped by SIGINT as Fly does, the server finishes a request already
    in progress before it exits."""
    port = _free_port()
    proc, marker = _start_server(tmp_path, port, request_seconds=1.5)
    try:
        thread, result = _request_in_background(port)
        _wait_for(marker)
        proc.send_signal(signal.SIGINT)
        thread.join(timeout=15)
        assert result.get("response") is not None, result
        assert result["response"].status_code == 200
        assert result["response"].text == "finished"
        # uvicorn re-raises the signal once it has shut down cleanly, so the
        # process ends by SIGINT, after the response was sent.
        assert proc.wait(timeout=10) in (0, -signal.SIGINT)
    finally:
        if proc.poll() is None:
            proc.kill()


def test_sigint_cuts_off_a_request_longer_than_the_drain(tmp_path):
    """The drain is bounded: a request still running when it ends is cut off
    and the process exits, instead of waiting for Fly's kill."""
    port = _free_port()
    proc, marker = _start_server(tmp_path, port, request_seconds=30, graceful=1)
    try:
        thread, result = _request_in_background(port)
        _wait_for(marker)
        started = time.monotonic()
        proc.send_signal(signal.SIGINT)
        proc.wait(timeout=10)
        assert time.monotonic() - started < 6
        thread.join(timeout=10)
        assert "response" not in result or result["response"].status_code != 200
    finally:
        if proc.poll() is None:
            proc.kill()
