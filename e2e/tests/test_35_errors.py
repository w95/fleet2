"""The control plane's error format: every error body is {detail, code,
request_id}, the request ID is the X-Request-ID header's, a client's safe ID
is kept and an unsafe one replaced; and no CORS with the default
configuration."""

import re
import uuid

import pytest

from harness import ADMIN, CONTROL, CONTROL2, HSTS, INTERNAL, KEY_A, KEY_B, Control, ip_of

UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")

# (method, path, token, json body, status, code)
ERRORS = [
    ("POST", "/sessions", None, {}, 401, "missing_credentials"),
    ("POST", "/sessions", "not-a-key", {}, 403, "invalid_api_key"),
    ("GET", "/api/ui/dashboard", KEY_A, None, 403, "invalid_admin_token"),
    ("GET", "/internal/resolve/" + "0" * 32, "wrong", None, 403, "invalid_internal_token"),
    ("GET", "/sessions/" + "0" * 32, KEY_A, None, 404, "session_not_found"),
    ("GET", "/internal/resolve/" + "0" * 32, INTERNAL, None, 404, "session_not_found"),
    ("GET", "/api/ui/machines/nosuchmachine", ADMIN, None, 404, "machine_not_found"),
    ("POST", "/api/ui/machines/nosuchmachine/stop", ADMIN, None, 404, "machine_not_found"),
    ("POST", "/no/such/route", None, {}, 405, "method_not_allowed"),
    ("POST", "/sessions", KEY_A, {"ttl": 5}, 422, "validation_error"),
    ("PATCH", "/sessions/" + "0" * 32 + "/extend", KEY_A, {"extend_by": 5}, 422, "validation_error"),
    ("DELETE", "/health", None, None, 405, "method_not_allowed"),
]


def call(api: Control, method, path, token, body, headers=None):
    h = {"Authorization": f"Bearer {token}"} if token else {}
    h.update(headers or {})
    return api.http.request(method, path, headers=h, json=body)


def check_error(r, status, code):
    assert r.status_code == status, (r.status_code, r.text)
    body = r.json()
    assert set(body) == {"detail", "code", "request_id"}, body
    assert body["code"] == code, body
    assert body["request_id"] == r.headers["x-request-id"]
    assert r.headers.get("strict-transport-security") == HSTS
    return body


@pytest.mark.parametrize("method,path,token,body,status,code", ERRORS,
                         ids=[f"{e[0]} {e[1][:28]} {e[4]}" for e in ERRORS])
def test_error_bodies_carry_a_code_and_the_request_id(control, method, path, token, body, status, code):
    check_error(call(control, method, path, token, body), status, code)


def test_refusals_from_the_pool_carry_codes(settled, control, db):
    s = control.create_ok(KEY_A, ttl=300)
    # Too long a TTL in total.
    check_error(control.extend(s["id"], 3600), 400, "ttl_limit_exceeded")
    # Another key's session.
    check_error(control.extend(s["id"], 60, KEY_B), 404, "session_not_found")
    # An admin action on a machine in the wrong state.
    cold = next(r["id"] for r in db.machines() if r["pool"] == "cold")
    check_error(control.post(f"/api/ui/machines/{cold}/stop", ADMIN), 409, "wrong_state")
    assert control.release(s["id"]).status_code == 200
    check_error(control.extend(s["id"], 60), 400, "session_not_live")


def test_success_carries_a_request_id_too(control):
    r = control.get("/health")
    assert r.status_code == 200 and UUID.fullmatch(r.headers["x-request-id"])


@pytest.mark.parametrize("given", ["e2e-trace-0123", "A" * 64, str(uuid.uuid4())])
def test_a_safe_client_request_id_is_kept(control, given):
    r = call(control, "GET", "/sessions/" + "0" * 32, KEY_A, None, {"X-Request-ID": given})
    assert check_error(r, 404, "session_not_found")["request_id"] == given
    assert control.get("/health", headers={"X-Request-ID": given}).headers["x-request-id"] == given


@pytest.mark.parametrize("given", ["has space", "A" * 65, "semi;colon", "quote\"d", "ünïcode"],
                         ids=["space", "too-long", "semicolon", "quote", "non-ascii"])
def test_an_unsafe_client_request_id_is_replaced(control, given):
    r = call(control, "GET", "/sessions/" + "0" * 32, KEY_A, None, {"X-Request-ID": given.encode()})
    body = check_error(r, 404, "session_not_found")
    assert body["request_id"] != given
    assert UUID.fullmatch(body["request_id"]), body


# --- CORS, off by default ---

ORIGINS = ["https://evil.example", "http://control:8080", "null", "https://fleet.example.com"]


def instances():
    return [Control(CONTROL)] + ([Control(CONTROL2)] if ip_of("control2") else [])


@pytest.mark.parametrize("origin", ORIGINS)
def test_no_cors_on_a_preflight(origin):
    for api in instances():
        r = api.http.options("/sessions", headers={
            "Origin": origin,
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "authorization,content-type",
        })
        assert not [h for h in r.headers if h.lower().startswith("access-control-")], dict(r.headers)


@pytest.mark.parametrize("origin", ORIGINS)
def test_no_cors_on_a_simple_request(origin):
    for api in instances():
        for path, token in (("/health", None), ("/pool/status", KEY_A), ("/sessions/x", KEY_A)):
            h = {"Origin": origin}
            if token:
                h["Authorization"] = f"Bearer {token}"
            r = api.http.get(path, headers=h)
            assert not [k for k in r.headers if k.lower().startswith("access-control-")], (path, dict(r.headers))
