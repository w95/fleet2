"""A session end to end: created through the API, reached through the proxy
over HTTP and WebSocket on the machine it was given, extended."""

import json
import re
from datetime import datetime, timedelta
from urllib.parse import urlsplit

from harness import DOMAIN, KEY_A, proxy_get, proxy_ws


def test_session_urls_point_at_the_proxy_domain(settled, control, db, fly):
    s = control.create_ok(KEY_A, ttl=300)
    sid = s["id"]
    assert re.fullmatch(r"[0-9a-f]{32}", sid)
    assert s["status"] == "live"
    assert s["proxy_url"] == f"https://{sid}.{DOMAIN}"
    assert s["websocket_url"] == f"wss://{sid}.{DOMAIN}"
    assert s["viewer_url"] == f"https://{sid}.{DOMAIN}/v1/sessions/debug"
    # A hot machine was free, so the session took it.
    assert s["machine_id"] in settled["hot"]

    row = db.session(sid)
    assert row["status"] == "live" and row["machine_id"] == s["machine_id"]
    machine = db.machine(s["machine_id"])
    assert machine["pool"] == "assigned" and machine["session_id"] == sid

    on_fly = fly.machine(s["machine_id"])
    assert on_fly["state"] == "started"
    assert on_fly["cordoned"] is False
    # One metadata write, the session's ID (real Fly answers 429 to a second
    # write sent straight after it).
    assert on_fly["config"]["metadata"] == {"session_id": sid}


def test_the_viewer_url_answers_through_the_proxy(settled, control):
    """viewer_url is Steel's live viewer page (/v1/sessions/debug); the
    Steel image has no /viewer route."""
    s = control.create_ok(KEY_A, ttl=300)
    sid = s["id"]
    path = urlsplit(s["viewer_url"]).path
    assert path == "/v1/sessions/debug"

    r = proxy_get(sid, path)
    assert r.status_code == 200, r.text
    assert r.headers["content-type"].startswith("text/html")
    assert proxy_get(sid, "/viewer").status_code == 404


def test_http_and_websocket_reach_the_sessions_machine(settled, control, browser):
    s = control.create_ok(KEY_A, ttl=300)
    sid, machine_id = s["id"], s["machine_id"]
    since = browser.last_seq()

    r = proxy_get(sid, "/json/version?probe=1")
    assert r.status_code == 200, r.text
    echo = r.json()
    assert echo["machine_id"] == machine_id
    assert echo["path"] == "/json/version"
    assert echo["query"] == "probe=1"
    # localhost: Chromium's DevTools endpoint, behind Steel, refuses any Host
    # that is not an IP address or localhost (the fake browser does too).
    assert echo["host"] == "localhost"

    with proxy_ws(sid, "/devtools/browser/e2e") as ws:
        hello = json.loads(ws.recv(timeout=10))
        assert hello == {"hello": True, "machine_id": machine_id, "path": "/devtools/browser/e2e"}
        ws.send("ping-1")
        assert json.loads(ws.recv(timeout=10)) == {"echo": "ping-1", "machine_id": machine_id}
        ws.send("ping-2")
        assert json.loads(ws.recv(timeout=10))["echo"] == "ping-2"

    # The fake browser saw both, pinned to the session's machine, and never
    # the control plane's internal token.
    seen = [e for e in browser.requests(since) if e["routed"]]
    assert {e["kind"] for e in seen} >= {"http", "ws"}
    assert all(e["machine_id"] == machine_id for e in seen)
    assert all("x-fleet-internal-token" not in e["headers"] for e in seen)


def test_two_sessions_reach_their_own_machines(settled, control):
    a = control.create_ok(KEY_A, ttl=300)
    b = control.create_ok(KEY_A, ttl=300)  # cold start: one machine was hot
    assert a["machine_id"] != b["machine_id"]
    for s in (a, b):
        r = proxy_get(s["id"], "/")
        assert r.status_code == 200, r.text
        assert r.json()["machine_id"] == s["machine_id"]
        with proxy_ws(s["id"]) as ws:
            assert json.loads(ws.recv(timeout=10))["machine_id"] == s["machine_id"]


def test_extend(settled, control, db):
    s = control.create_ok(KEY_A, ttl=120)
    before = db.session(s["id"])
    r = control.extend(s["id"], 300)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["id"] == s["id"]
    assert body["ttl"] == 420
    assert datetime.fromisoformat(body["new_expires_at"]) == before["expires_at"] + timedelta(seconds=300)
    after = db.session(s["id"])
    assert after["expires_at"] == before["expires_at"] + timedelta(seconds=300)
    assert control.session(s["id"]).json()["ttl"] == 420
    ext = db.query("SELECT * FROM session_extensions WHERE session_id = %s", s["id"])
    assert len(ext) == 1 and ext[0]["extended_by"] == 300

    # Past the maximum total TTL (3600s): refused, nothing changed.
    r = control.extend(s["id"], 3600)
    assert r.status_code == 400, r.text
    assert db.session(s["id"])["expires_at"] == after["expires_at"]

    # Still routable after the extend.
    assert proxy_get(s["id"], "/").status_code == 200
