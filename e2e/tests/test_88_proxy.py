"""The proxy's limits and error answers (proxy/main.go), with the short
limits docker-compose.yml sets: header read 2s, request body idle 2s,
upstream response headers 3s, keep-alive idle 5s, headers 8 KiB."""

import json
import socket
import threading
import time

import httpx
import pytest

from harness import DOMAIN, KEY_A, PROXY_HOST, PROXY_PORT, proxy_get, proxy_healthy, proxy_ws, wait_until

READ_HEADER_TIMEOUT = 2
BODY_IDLE_TIMEOUT = 2
UPSTREAM_HEADER_TIMEOUT = 3
IDLE_TIMEOUT = 5
LONGEST = max(READ_HEADER_TIMEOUT, BODY_IDLE_TIMEOUT, UPSTREAM_HEADER_TIMEOUT, IDLE_TIMEOUT)


def raw(timeout: float = 30) -> socket.socket:
    sock = socket.create_connection((PROXY_HOST, PROXY_PORT), timeout=timeout)
    sock.settimeout(timeout)
    return sock


def read_until_closed(sock: socket.socket) -> bytes:
    data = b""
    while True:
        try:
            chunk = sock.recv(65536)
        except ConnectionResetError:
            return data
        if not chunk:
            return data
        data += chunk


def status_and_body(raw_response: bytes) -> tuple[int, dict | None]:
    head, _, body = raw_response.partition(b"\r\n\r\n")
    status = int(head.split(b" ", 2)[1])
    try:
        # A chunked body: take the JSON object out of it.
        start, end = body.index(b"{"), body.rindex(b"}") + 1
        return status, json.loads(body[start:end])
    except ValueError:
        return status, None


@pytest.fixture
def session(settled, control):
    return control.create_ok(KEY_A, ttl=300)


def test_partial_headers_are_cut_off_after_the_header_timeout(session):
    sock = raw()
    began = time.monotonic()
    sock.sendall(f"GET / HTTP/1.1\r\nHost: {session['id']}.{DOMAIN}\r\nX-Slow: ".encode())
    read_until_closed(sock)
    took = time.monotonic() - began
    assert READ_HEADER_TIMEOUT - 0.5 <= took <= READ_HEADER_TIMEOUT + 3, took


def test_a_stalled_request_body_answers_408(session, browser):
    since = browser.last_seq()
    sock = raw()
    sock.sendall(
        f"POST /upload HTTP/1.1\r\nHost: {session['id']}.{DOMAIN}\r\n"
        f"Content-Type: text/plain\r\nContent-Length: 100\r\n\r\nonly ten b".encode()
    )
    began = time.monotonic()
    status, body = status_and_body(read_until_closed(sock))
    took = time.monotonic() - began
    assert status == 408, body
    assert body == {"error": "request_timeout", "message": "request body timed out"}
    assert BODY_IDLE_TIMEOUT - 0.5 <= took <= BODY_IDLE_TIMEOUT + 3, took
    # The machine was reached; it just never got the whole body.
    assert any(e["path"] == "/upload" for e in browser.requests(since))


def test_a_browser_that_never_answers_gives_504(session):
    began = time.monotonic()
    r = proxy_get(session["id"], "/_hang?seconds=20")
    took = time.monotonic() - began
    assert r.status_code == 504, r.text
    assert r.json() == {"error": "upstream_error", "message": "browser timed out"}
    assert UPSTREAM_HEADER_TIMEOUT - 0.5 <= took <= UPSTREAM_HEADER_TIMEOUT + 3, took


def test_a_slow_browser_within_the_limit_is_waited_for(session):
    r = proxy_get(session["id"], f"/_hang?seconds={UPSTREAM_HEADER_TIMEOUT - 1.5}")
    assert r.status_code == 200 and r.json()["hung"] is True


def test_a_websocket_outlives_every_proxy_timeout(session):
    with proxy_ws(session["id"], "/devtools/browser/long") as ws:
        assert json.loads(ws.recv(timeout=10))["machine_id"] == session["machine_id"]
        # Silent for longer than every limit, then still working.
        quiet_until = time.monotonic() + LONGEST + 2
        wait_until(lambda: time.monotonic() > quiet_until, LONGEST + 5, what="a quiet spell",
                   interval=0.5)
        ws.send("after the quiet")
        assert json.loads(ws.recv(timeout=5))["echo"] == "after the quiet"
        # And busy for as long again.
        end = time.monotonic() + LONGEST + 2
        n = 0
        while time.monotonic() < end:
            n += 1
            ws.send(f"busy {n}")
            assert json.loads(ws.recv(timeout=5))["echo"] == f"busy {n}"
            time.sleep(0.5)


def test_headers_over_the_limit_are_refused(session, browser):
    since = browser.last_seq()
    r = proxy_get(session["id"], "/", headers={"X-Big": "x" * 16_000})
    assert r.status_code == 431, r.text
    assert browser.requests(since) == []


def test_a_client_that_hangs_up_is_logged_as_499(session, docker):
    def hang_up():
        try:
            proxy_get(session["id"], "/_hang?seconds=10", timeout=1.0)
        except httpx.TimeoutException:
            pass

    hang_up()
    line = f"Client closed the request before the machine answered (session {session['id']}"
    wait_until(lambda: line in docker.logs("proxy"), 10, what="the proxy logs the hang-up")
    # Not reported as an upstream failure.
    assert f"Proxy error for session {session['id']}" not in docker.logs("proxy")


# --- Failure answers ---


@pytest.fixture
def browser_down(docker, browser):
    docker.stop("fakebrowser", timeout=2)
    yield
    docker.start("fakebrowser")
    wait_until(lambda: browser.http.get("/_fake/health").status_code == 200, 30,
               what="the fake browser is back")


@pytest.mark.disruptive
def test_an_unreachable_browser_answers_502_without_internals(session, browser_down):
    """Was F5 (fixed): the body carried Go's dial error."""
    r = proxy_get(session["id"], "/")
    assert r.status_code == 502
    assert r.json() == {"error": "upstream_error", "message": "browser unreachable"}


# --- Draining on a stop ---


@pytest.mark.disruptive
def test_a_stop_drains_requests_in_flight(session, docker, browser):
    """SIGTERM: the proxy stops taking connections and lets a request in
    flight finish (PROXY_SHUTDOWN_TIMEOUT, 4s by default), then exits."""
    result = {}

    def slow():
        try:
            result["r"] = proxy_get(session["id"], "/_hang?seconds=2")
        except httpx.HTTPError as e:
            result["error"] = repr(e)

    since = browser.last_seq()
    thread = threading.Thread(target=slow)
    thread.start()
    wait_until(lambda: any(e["path"] == "/_hang" for e in browser.requests(since)), 5,
               what="the request reaches the browser")
    try:
        docker.kill("proxy", signal="SIGTERM")
        thread.join(15)
        assert "r" in result, result
        assert result["r"].status_code == 200 and result["r"].json()["hung"] is True
        wait_until(lambda: not docker.state("proxy")["Running"], 15, what="the proxy exits")
        assert docker.state("proxy")["ExitCode"] == 0
    finally:
        docker.start("proxy")
        wait_until(proxy_healthy, 30, what="the proxy is back")
