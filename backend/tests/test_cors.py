"""CORS: off unless CORS_ALLOWED_ORIGINS names exact origins, never with
credentials, and never a wildcard.

The dashboard is same-origin, the Vite dev server proxies the API, and the
public API is called from servers, so by default no cross-origin browser
call is allowed: no CORS headers, ever. The configured cases run against a
small app given the same middleware the real one installs.
"""

import pytest
from fastapi import Depends, FastAPI
from fastapi.middleware.cors import CORSMiddleware
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError

from app.auth.dependencies import verify_api_key
from app.config import Settings, canonical_origin, parse_origins, settings
from app.errors import RequestIdMiddleware, install_error_handlers
from app.main import app, install_cors

ALLOWED = "https://dashboard.example.com"
OTHER = "https://evil.example.net"


def preflight(origin: str, method: str = "POST", headers: str = "authorization,content-type"):
    return {
        "Origin": origin,
        "Access-Control-Request-Method": method,
        "Access-Control-Request-Headers": headers,
    }


def cors_headers(response) -> dict:
    return {k: v for k, v in response.headers.items() if k.startswith("access-control-")}


# ---------------------------------------------------------------------------
# Default: no origin configured
# ---------------------------------------------------------------------------


@pytest.fixture
async def default_client():
    """The real app. Only requests that never reach the database: no
    credentials, an unknown route, a preflight."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as http:
        yield http


def test_the_app_installs_no_cors_middleware_by_default():
    assert settings.cors_origin_list == []
    assert not any(m.cls is CORSMiddleware for m in app.user_middleware)


@pytest.mark.parametrize("origin", [ALLOWED, OTHER, "null"])
@pytest.mark.parametrize("path", ["/sessions", "/api/ui/dashboard", "/health"])
async def test_a_preflight_gets_no_cors_headers_by_default(default_client, origin, path):
    response = await default_client.options(path, headers=preflight(origin))

    assert cors_headers(response) == {}
    # Answered as any OPTIONS request: no route takes it.
    assert response.status_code == 405


@pytest.mark.parametrize("origin", [ALLOWED, OTHER])
async def test_a_simple_request_gets_no_cors_headers_by_default(default_client, origin):
    ok = await default_client.get("/health", headers={"Origin": origin})
    refused = await default_client.get("/sessions/none", headers={"Origin": origin})
    missing = await default_client.get("/no-such-route", headers={"Origin": origin})

    assert ok.status_code == 200 and cors_headers(ok) == {}
    assert refused.status_code == 401 and cors_headers(refused) == {}
    assert missing.status_code == 404 and cors_headers(missing) == {}


# ---------------------------------------------------------------------------
# Configured
# ---------------------------------------------------------------------------


def configured_app(origins: list[str]) -> FastAPI:
    """The real app's error handling, CORS and request ID, around two
    routes shaped like the API's."""
    small = FastAPI()
    install_error_handlers(small)

    @small.get("/health")
    async def health():
        return {"status": "ok"}

    @small.post("/sessions")
    async def create(api_key: str = Depends(verify_api_key)):
        return {"id": "s1"}

    @small.delete("/sessions/{session_id}")
    async def release(session_id: str, api_key: str = Depends(verify_api_key)):
        return {"status": "released"}

    assert install_cors(small, origins) is True
    small.add_middleware(RequestIdMiddleware)
    return small


@pytest.fixture
async def configured(monkeypatch):
    monkeypatch.setattr(settings, "api_keys", "k")
    small = configured_app([ALLOWED, "http://localhost:5173"])
    async with AsyncClient(transport=ASGITransport(app=small), base_url="http://t") as http:
        yield http


@pytest.mark.parametrize("method", ["POST", "DELETE", "PATCH", "GET"])
async def test_a_preflight_from_an_allowed_origin_is_answered(configured, method):
    response = await configured.options("/sessions", headers=preflight(ALLOWED, method))

    assert response.status_code == 200
    headers = cors_headers(response)
    assert headers["access-control-allow-origin"] == ALLOWED
    assert "access-control-allow-credentials" not in headers
    assert method in headers["access-control-allow-methods"]
    allowed = {h.strip().lower() for h in headers["access-control-allow-headers"].split(",")}
    assert {"authorization", "content-type", "x-request-id"} <= allowed
    # Every response carries a request ID, preflights included.
    assert response.headers["x-request-id"]


async def test_a_simple_request_from_an_allowed_origin_may_read_the_response(configured):
    response = await configured.post(
        "/sessions", headers={"Origin": ALLOWED, "Authorization": "Bearer k"}
    )

    assert response.status_code == 200
    headers = cors_headers(response)
    assert headers["access-control-allow-origin"] == ALLOWED
    assert "access-control-allow-credentials" not in headers
    assert headers["access-control-expose-headers"].lower() == "x-request-id"


async def test_an_error_from_an_allowed_origin_is_readable_too(configured):
    response = await configured.post("/sessions", headers={"Origin": ALLOWED})

    assert response.status_code == 401
    assert response.json()["code"] == "missing_credentials"
    assert cors_headers(response)["access-control-allow-origin"] == ALLOWED


async def test_a_second_allowed_origin_is_answered_with_itself(configured):
    origin = "http://localhost:5173"
    response = await configured.options("/sessions", headers=preflight(origin))

    assert cors_headers(response)["access-control-allow-origin"] == origin


@pytest.mark.parametrize(
    "origin",
    [
        OTHER,
        "null",
        # Exact match only: no suffix, prefix, scheme or port variants.
        "https://dashboard.example.com.evil.net",
        "https://evil-dashboard.example.com",
        "http://dashboard.example.com",
        "https://dashboard.example.com:8443",
        "http://localhost:5174",
    ],
)
async def test_a_preflight_from_another_origin_is_refused(configured, origin):
    response = await configured.options("/sessions", headers=preflight(origin))

    assert response.status_code == 400
    assert "access-control-allow-origin" not in cors_headers(response)


@pytest.mark.parametrize("origin", [OTHER, "null", "https://dashboard.example.com.evil.net"])
async def test_a_simple_request_from_another_origin_gets_no_cors_headers(configured, origin):
    response = await configured.post(
        "/sessions", headers={"Origin": origin, "Authorization": "Bearer k"}
    )

    # The server still answers (CORS is enforced by the browser), but the
    # browser will not let the other origin's page read it.
    assert response.status_code == 200
    assert "access-control-allow-origin" not in cors_headers(response)


async def test_a_preflight_for_a_header_the_api_does_not_take_is_refused(configured):
    response = await configured.options(
        "/sessions", headers=preflight(ALLOWED, headers="authorization,x-custom")
    )

    assert response.status_code == 400


async def test_a_request_without_an_origin_is_unaffected(configured):
    response = await configured.get("/health")

    assert response.status_code == 200
    assert cors_headers(response) == {}


def test_no_origins_installs_nothing():
    small = FastAPI()

    assert install_cors(small, []) is False
    assert small.user_middleware == []


# ---------------------------------------------------------------------------
# The setting
# ---------------------------------------------------------------------------


def make_settings(value: str) -> Settings:
    return Settings(_env_file=None, cors_allowed_origins=value)


@pytest.mark.parametrize(
    "value, expected",
    [
        ("", []),
        ("  ", []),
        (ALLOWED, [ALLOWED]),
        (f" {ALLOWED} , http://localhost:5173 ,", [ALLOWED, "http://localhost:5173"]),
        ("http://127.0.0.1:8080", ["http://127.0.0.1:8080"]),
        ("http://[::1]:5173", ["http://[::1]:5173"]),
    ],
)
def test_the_setting_is_a_comma_separated_list_of_origins(value, expected):
    assert make_settings(value).cors_origin_list == expected


def test_the_setting_is_read_from_the_environment(monkeypatch):
    monkeypatch.setenv("CORS_ALLOWED_ORIGINS", ALLOWED)

    assert Settings(_env_file=None).cors_origin_list == [ALLOWED]


@pytest.mark.parametrize(
    "value",
    ["*", f"{ALLOWED},*", " * ", "https://*.example.com", "https://*"],
)
def test_a_wildcard_is_refused_at_startup(value):
    with pytest.raises(ValidationError, match="CORS_ALLOWED_ORIGINS must list exact origins"):
        make_settings(value)


def test_a_wildcard_in_the_environment_stops_the_settings_loading(monkeypatch):
    monkeypatch.setenv("CORS_ALLOWED_ORIGINS", "*")

    with pytest.raises(ValidationError, match="would allow any site"):
        Settings(_env_file=None)


def test_null_is_refused():
    with pytest.raises(ValidationError, match="must not contain 'null'"):
        make_settings(f"{ALLOWED},null")


@pytest.mark.parametrize(
    "value",
    [
        f"{ALLOWED}/",
        f"{ALLOWED}/app",
        "dashboard.example.com",
        "ftp://dashboard.example.com",
        "https://",
        "https://user@dashboard.example.com",
        "http://a:b:c",
        "https://a..example.com",
        "https://-a.example.com",
        "https://a_b.example.com",
        "https://dashboard.example.com:0",
        "https://dashboard.example.com:70000",
        "http://[::1",
        "http://[not-an-address]",
    ],
)
def test_anything_but_an_exact_origin_is_refused(value):
    with pytest.raises(ValidationError, match="is not an origin"):
        make_settings(value)


@pytest.mark.parametrize(
    "value, canonical",
    [
        # Starlette compares exactly and browsers send the canonical form,
        # so each of these would be accepted and then never match.
        ("https://Dashboard.Example.com", "https://dashboard.example.com"),
        ("HTTPS://dashboard.example.com", "https://dashboard.example.com"),
        ("https://dashboard.example.com.", "https://dashboard.example.com"),
        ("https://a.example.", "https://a.example"),
        ("https://dashboard.example.com:443", "https://dashboard.example.com"),
        ("http://localhost:80", "http://localhost"),
        ("https://dashboard.example.com:", "https://dashboard.example.com"),
        ("https://dashboard.example.com/", "https://dashboard.example.com"),
        ("https://dashboard.example.com/app", "https://dashboard.example.com"),
        ("https://user:pw@dashboard.example.com", "https://dashboard.example.com"),
        ("https://dashboard.example.com?x=1", "https://dashboard.example.com"),
        ("http://[0:0:0:0:0:0:0:1]:5173", "http://[::1]:5173"),
        ("http://[::ABCD]", "http://[::abcd]"),
        ("https://bücher.example", "https://xn--bcher-kva.example"),
    ],
)
def test_an_origin_not_in_canonical_form_is_refused_with_that_form(value, canonical):
    with pytest.raises(ValidationError) as raised:
        make_settings(value)

    message = str(raised.value)
    assert "would never match" in message
    assert f"write {canonical!r}" in message


@pytest.mark.parametrize(
    "value",
    [
        "https://dashboard.example.com",
        "http://localhost:5173",
        "https://dashboard.example.com:8443",
        "http://127.0.0.1:8080",
        "http://[::1]:5173",
        "https://xn--bcher-kva.example",
    ],
)
def test_canonical_origins_are_accepted_as_they_are(value):
    assert canonical_origin(value) == value
    assert make_settings(value).cors_origin_list == [value]


def test_parse_origins_raises_value_error():
    with pytest.raises(ValueError):
        parse_origins("*")
