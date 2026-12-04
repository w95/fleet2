"""Shutdown on deploy: requests in flight finish before Fly kills the process.

Fly sends SIGINT, waits ``kill_timeout`` (fly.toml), then kills. The server
must drain requests in flight, including a synchronous release, and then run
the lifespan shutdown, all inside that window."""

import os
import pathlib
import signal
import socket
import subprocess
import sys
import textwrap
import time
import tomllib

import httpx

from app.db import engine as db_engine
from app.serve import GRACEFUL_SHUTDOWN_SECONDS, build_config
from app.services.machine_flows import RELEASE_LIMIT_SECONDS
from app.workers import leader

ROOT = pathlib.Path(__file__).resolve().parents[2]
BACKEND = ROOT / "backend"


def test_graceful_shutdown_outlasts_a_synchronous_release():
    assert GRACEFUL_SHUTDOWN_SECONDS >= RELEASE_LIMIT_SECONDS + 5
    assert build_config().timeout_graceful_shutdown == GRACEFUL_SHUTDOWN_SECONDS


def test_kill_timeout_covers_the_whole_shutdown():
    config = tomllib.loads((ROOT / "fly.toml").read_text())
    kill_timeout = config["kill_timeout"]
    lifespan_shutdown = (
        leader.RELEASE_CALL_SECONDS
        + leader.SHUTDOWN_CLOSE_WAIT_SECONDS
        + db_engine.DISPOSE_SECONDS
        + db_engine.DISPOSE_GRACE_SECONDS
    )
    # Margin for cancelling and joining the workers.
    assert kill_timeout >= GRACEFUL_SHUTDOWN_SECONDS + lifespan_shutdown + 10
    assert kill_timeout <= 300  # Fly's maximum


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_sigint_lets_a_request_in_flight_finish(tmp_path):
    """The real server, built by build_config, stopped by SIGINT as Fly does,
    finishes a request already in progress before it exits."""
    (tmp_path / "slowapp.py").write_text(
        textwrap.dedent(
            """
            import asyncio

            async def app(scope, receive, send):
                if scope["type"] != "http":
                    return
                await asyncio.sleep(1.5)
                await send({"type": "http.response.start", "status": 200, "headers": []})
                await send({"type": "http.response.body", "body": b"finished"})
            """
        )
    )
    port = _free_port()
    code = textwrap.dedent(
        f"""
        import uvicorn
        from app.serve import build_config, dual_stack_socket
        config = build_config("slowapp:app")
        uvicorn.Server(config).run(sockets=[dual_stack_socket({port})])
        """
    )
    env = {**os.environ, "PYTHONPATH": f"{tmp_path}{os.pathsep}{BACKEND}"}
    proc = subprocess.Popen([sys.executable, "-c", code], env=env, cwd=BACKEND)
    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                break
            except OSError:
                time.sleep(0.1)
        else:
            raise AssertionError("server did not start")

        with httpx.Client(timeout=10) as client:
            import threading

            result = {}

            def call():
                result["response"] = client.get(f"http://127.0.0.1:{port}/")

            thread = threading.Thread(target=call)
            thread.start()
            time.sleep(0.5)  # the request is now in flight
            proc.send_signal(signal.SIGINT)
            thread.join(timeout=10)

        assert result["response"].status_code == 200
        assert result["response"].text == "finished"
        # uvicorn re-raises the signal once it has shut down cleanly, so the
        # process ends by SIGINT, after the response was sent.
        assert proc.wait(timeout=10) in (0, -signal.SIGINT)
    finally:
        if proc.poll() is None:
            proc.kill()
