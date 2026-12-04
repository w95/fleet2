"""Who can reach what: the internal resolve endpoint, sessions of another API
key, unknown sessions, the proxy's direct machine route, the admin API."""

from harness import ADMIN, INTERNAL, KEY_A, KEY_B, proxy_get


def test_resolve_needs_the_internal_token(settled, control):
    s = control.create_ok(KEY_A, ttl=300)
    assert control.resolve(s["id"], token=None).status_code == 401
    assert control.resolve(s["id"], token="wrong").status_code == 403
    assert control.resolve(s["id"], token=KEY_A).status_code == 403
    r = control.resolve(s["id"])
    assert r.status_code == 200
    assert r.json() == {"machine_id": s["machine_id"], "status": "live"}
    r = control.resolve("0" * 32)
    assert r.status_code == 404
    assert r.json()["detail"]["error"] == "session_not_found"


def test_another_keys_session_answers_404_like_an_unknown_one(settled, control, db):
    s = control.create_ok(KEY_A, ttl=300)
    unknown = "f" * 32
    for call in (
        lambda sid: control.session(sid, KEY_B),
        lambda sid: control.extend(sid, 60, KEY_B),
        lambda sid: control.release(sid, KEY_B),
    ):
        theirs, missing = call(s["id"]), call(unknown)
        assert theirs.status_code == 404, theirs.text
        # The same answer, but for this request's own ID.
        a, b = theirs.json(), missing.json()
        assert a.pop("request_id") != b.pop("request_id")
        assert (theirs.status_code, a) == (missing.status_code, b)
        assert a == {"detail": "Session not found", "code": "session_not_found"}
    # Nothing happened to it.
    row = db.session(s["id"])
    assert row["status"] == "live" and row["ttl"] == 300
    assert control.session(s["id"], KEY_A).status_code == 200


def test_the_public_api_needs_a_valid_key(control):
    assert control.post("/sessions", None, json={}).status_code == 401
    assert control.post("/sessions", "not-a-key", json={}).status_code == 403
    assert control.post("/sessions", ADMIN, json={}).status_code == 403
    assert control.get("/pool/status", INTERNAL).status_code == 403


def test_the_admin_api_needs_the_admin_token(control):
    assert control.get("/api/ui/dashboard").status_code == 401
    assert control.get("/api/ui/dashboard", KEY_A).status_code == 403
    assert control.post("/api/ui/pool/stop", KEY_A).status_code == 403
    assert control.post("/api/ui/pool/stop", INTERNAL).status_code == 403
    assert control.get("/api/ui/dashboard", ADMIN).status_code == 200


def test_unknown_session_answers_404_through_the_proxy(browser):
    since = browser.last_seq()
    for subdomain in ("0" * 32, "no-such-session"):
        r = proxy_get(subdomain, "/")
        assert r.status_code == 404, r.text
        assert r.json() == {"error": "session_error", "message": "session not found"}
    # Not a valid subdomain at all.
    r = proxy_get("Has.Dots", "/")
    assert r.status_code == 404
    assert browser.requests(since) == []


def test_another_keys_session_is_reachable_by_its_id_alone(settled, control):
    """The proxy knows no API keys: the session ID is the credential
    (README, Session Flow). Recorded here so that a change is noticed."""
    s = control.create_ok(KEY_A, ttl=300)
    assert control.session(s["id"], KEY_B).status_code == 404
    r = proxy_get(s["id"], "/")
    assert r.status_code == 200 and r.json()["machine_id"] == s["machine_id"]


def test_machine_ids_are_not_publicly_routable(settled, control, browser):
    s = control.create_ok(KEY_A, ttl=300)
    machine_id = s["machine_id"]
    since = browser.last_seq()
    # As a public subdomain a machine ID is just an unknown session.
    r = proxy_get(machine_id, "/")
    assert r.status_code == 404
    r = proxy_get(machine_id, "/", headers={"X-Fleet-Internal-Token": "wrong"})
    assert r.status_code == 403
    assert browser.requests(since) == []
    # With the token, the internal route reaches the machine, and the token
    # is stripped on the way.
    r = proxy_get(machine_id, "/internal-route", headers={"X-Fleet-Internal-Token": INTERNAL})
    assert r.status_code == 200, r.text
    assert r.json()["machine_id"] == machine_id
    assert "x-fleet-internal-token" not in r.json()["headers"]
