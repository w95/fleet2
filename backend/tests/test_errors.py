"""Error responses: a stable code and a request ID on every error, and no
internal detail (exception text, internal URLs, private addresses) in any
response. The detail goes to the log line, with the request's ID.

Each route that used to send an exception's text is driven here with an
exception whose text holds a fake secret: an internal Fly API URL and a
private IPv6 address. It must be in neither the body nor the headers, and
must be in a log record carrying the response's request ID.
"""

import logging
import re
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.config import settings
from app.db.engine import get_db
from app.errors import accept_request_id, describe
from app.main import HSTS_HEADER, app
from app.routers import sessions as sessions_router
from app.routers import ui
from app.routers.sessions import set_pool_manager
from app.routers.ui import set_services
from app.services import machine_flows
from app.services.pool_manager import (
    ExtendRefused,
    LockBusy,
    PoolManager,
)
from app.services.proxy_service import ProxyService
from tests.worker_support import (
    commit,
    file_engine,
    flow_service,
    machine,
    row,
    sessions_for,
)

INTERNAL_URL = "http://_api.internal:4280/v1/apps/x"
PRIVATE_IP = "fdaa::3"
SECRET = f"POST {INTERNAL_URL} via {PRIVATE_IP} refused"
SECRETS = (INTERNAL_URL, "_api.internal", PRIVATE_IP)

KEY = {"Authorization": "Bearer k"}
ADMIN = {"Authorization": "Bearer admin-secret"}
UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")


@pytest_asyncio.fixture
async def factory(tmp_path):
    engine = await file_engine(tmp_path / "errors.db")
    yield sessions_for(engine)
    await engine.dispose()


@pytest_asyncio.fixture
async def api(factory, monkeypatch):
    """The real app over a SQLite file, a real PoolManager over a mocked Fly
    service (``api.svc``)."""

    async def override_get_db():
        async with factory() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    monkeypatch.setattr(settings, "api_keys", "k")
    monkeypatch.setattr(settings, "admin_token", "admin-secret")
    monkeypatch.setattr(machine_flows, "UNCORDON_BACKOFF_SECONDS", 0)
    app.dependency_overrides[get_db] = override_get_db
    svc = flow_service()
    pm = PoolManager(svc, MagicMock(), ProxyService(svc), session_factory=factory)
    set_pool_manager(pm)
    set_services(svc, pm)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as http:
        http.svc = svc
        http.pm = pm
        yield http
    app.dependency_overrides.clear()


@pytest.fixture
def logs(caplog):
    caplog.set_level(logging.INFO)
    return caplog


def failing_pool_manager(monkeypatch, **methods) -> MagicMock:
    """A PoolManager whose named methods raise, installed in both routers."""
    pm = MagicMock(spec=PoolManager)
    for name, exc in methods.items():
        setattr(pm, name, AsyncMock(side_effect=exc))
    monkeypatch.setattr(sessions_router, "_pool_manager", pm)
    monkeypatch.setattr(ui, "_pool_manager", pm)
    return pm


def assert_hidden(response: httpx.Response) -> None:
    """No secret in the body or in any header."""
    body = response.text
    headers = "\n".join(f"{k}: {v}" for k, v in response.headers.items())
    for secret in SECRETS:
        assert secret not in body, body
        assert secret not in headers, headers


def assert_logged(caplog, response: httpx.Response) -> logging.LogRecord:
    """A record holding the secret (in its message or its traceback),
    written for this response's request."""
    request_id = response.headers["x-request-id"]
    for record in caplog.records:
        text = record.getMessage()
        if record.exc_info:
            text += logging.Formatter().formatException(record.exc_info)
        if INTERNAL_URL in text and PRIVATE_IP in text and record.request_id == request_id:
            return record
    raise AssertionError(
        f"secret not logged for request {request_id}; records: "
        f"{[(r.request_id, r.getMessage()) for r in caplog.records]}"
    )


def assert_error(response: httpx.Response, status: int, code: str) -> dict:
    assert response.status_code == status, response.text
    body = response.json()
    assert set(body) == {"detail", "code", "request_id"}
    assert body["code"] == code
    assert body["request_id"] == response.headers["x-request-id"]
    return body


# ---------------------------------------------------------------------------
# Session creation, public and admin
# ---------------------------------------------------------------------------

CREATE = [
    pytest.param(("/sessions", KEY), id="public"),
    pytest.param(("/api/ui/sessions/create", ADMIN), id="admin"),
]


@pytest.mark.parametrize("route", CREATE)
@pytest.mark.parametrize(
    "exc",
    [
        httpx.ConnectError(SECRET),
        # A RuntimeError used to be sent as it was, with 503.
        RuntimeError(SECRET),
        KeyError(SECRET),
    ],
    ids=["httpx", "runtime", "other"],
)
async def test_an_unexpected_create_failure_says_only_that_it_failed(
    api, logs, monkeypatch, route, exc
):
    failing_pool_manager(monkeypatch, create_session=exc)
    path, headers = route

    response = await api.post(path, json={"ttl": 300}, headers=headers)

    body = assert_error(response, 502, "session_create_failed")
    assert body["detail"] == "Failed to create session"
    assert type(exc).__name__ not in response.text
    assert_hidden(response)
    record = assert_logged(logs, response)
    assert record.levelno == logging.ERROR and record.exc_info


@pytest.mark.parametrize("route", CREATE)
async def test_failed_cold_starts_answer_pool_exhausted_without_the_fly_error(
    api, factory, logs, route
):
    await commit(factory, machine("m1", "cold"))
    api.svc.start_machine.side_effect = RuntimeError(SECRET)
    path, headers = route

    response = await api.post(path, json={"ttl": 300}, headers=headers)

    body = assert_error(response, 503, "pool_exhausted")
    assert body["detail"] == "No machines available (hot=0, cold exhausted)"
    assert_hidden(response)
    assert_logged(logs, response)
    assert (await row(factory, "m1")).pool == "starting"


async def test_an_empty_pool_answers_pool_exhausted(api):
    response = await api.post("/sessions", json={"ttl": 300}, headers=KEY)

    body = assert_error(response, 503, "pool_exhausted")
    assert body["detail"] == "No machines available in pool"


@pytest.mark.parametrize("route", CREATE)
async def test_a_failed_allocation_keeps_its_outcome_message_and_hides_the_fly_error(
    api, factory, logs, route
):
    await commit(factory, machine("m_hot", "hot"))
    api.svc.uncordon.side_effect = RuntimeError(SECRET)
    path, headers = route

    response = await api.post(path, json={"ttl": 300}, headers=headers)

    body = assert_error(response, 502, "allocation_failed")
    assert body["detail"] == (
        "Failed to create session: Machine m_hot could not be made routable; "
        "the session was ended and its machine stopped"
    )
    assert_hidden(response)
    assert_logged(logs, response)


async def test_create_without_a_proxy_domain_on_fly_keeps_its_message(
    api, factory, monkeypatch
):
    monkeypatch.setenv("FLY_APP_NAME", "fleet-control")
    monkeypatch.setattr(settings, "browser_proxy_domain", "")

    response = await api.post("/sessions", json={"ttl": 300}, headers=KEY)

    body = assert_error(response, 503, "session_routing_not_configured")
    assert body["detail"] == (
        "Session routing is not configured: BROWSER_PROXY_DOMAIN must be set "
        "when running on Fly"
    )


async def test_create_while_paused_answers_pool_paused(api, factory):
    from app.db.models import PoolConfig

    await commit(factory, PoolConfig(id=1, paused=True), machine("m_hot", "hot"))

    response = await api.post("/sessions", json={"ttl": 300}, headers=KEY)

    body = assert_error(response, 503, "pool_paused")
    assert body["detail"] == "The pool is paused; no sessions or machines are allocated"


# ---------------------------------------------------------------------------
# Lock waits: the message is kept, the database error behind it is not sent
# ---------------------------------------------------------------------------


def lock_busy(message: str | None = None) -> LockBusy:
    """A LockBusy caused by a database error that names a private host."""
    try:
        raise LockBusy(message) from RuntimeError(SECRET)
    except LockBusy as e:
        return e


@pytest.mark.parametrize(
    "method, path, headers, body, pm_method",
    [
        ("POST", "/sessions", KEY, {"ttl": 300}, "create_session"),
        ("POST", "/api/ui/sessions/create", ADMIN, None, "create_session"),
        ("DELETE", "/api/ui/sessions/s1", ADMIN, None, "release_session"),
        ("POST", "/api/ui/machines/m1/stop", ADMIN, None, "admin_stop_machine"),
        ("POST", "/api/ui/machines/m1/start", ADMIN, None, "admin_start_machine"),
        ("DELETE", "/api/ui/machines/m1", ADMIN, None, "admin_destroy_machine"),
    ],
)
async def test_a_lock_timeout_keeps_its_message_and_hides_its_cause(
    api, logs, monkeypatch, method, path, headers, body, pm_method
):
    failing_pool_manager(monkeypatch, **{pm_method: lock_busy()})

    response = await api.request(method, path, json=body, headers=headers)

    answer = assert_error(response, 503, "lock_timeout")
    assert answer["detail"] == LockBusy.NOTHING_CHANGED
    assert_hidden(response)
    assert_logged(logs, response)


async def test_public_release_and_extend_lock_timeouts(api, factory, logs, monkeypatch):
    """Both look the session up first (ownership), then call the manager."""
    from tests.test_phased_units import live_session

    await commit(factory, machine("m1", "assigned", session_id="s1"), live_session("s1", "m1"))
    failing_pool_manager(
        monkeypatch, release_session=lock_busy(), extend_session=lock_busy()
    )

    released = await api.delete("/sessions/s1", headers=KEY)
    extended = await api.patch(
        "/sessions/s1/extend", json={"extend_by": 60}, headers=KEY
    )

    for response in (released, extended):
        assert assert_error(response, 503, "lock_timeout")["detail"] == (
            LockBusy.NOTHING_CHANGED
        )
        assert_hidden(response)
        assert_logged(logs, response)


# ---------------------------------------------------------------------------
# Extend
# ---------------------------------------------------------------------------


async def test_an_unexpected_extend_error_is_a_500_without_its_text(
    api, factory, logs, monkeypatch
):
    """Only the refusals extend anticipates are 400s with their message. Any
    other ValueError (from a library, say) used to be a 400 carrying its text."""
    from tests.test_phased_units import live_session

    await commit(factory, machine("m1", "assigned", session_id="s1"), live_session("s1", "m1"))
    failing_pool_manager(monkeypatch, extend_session=ValueError(SECRET))

    response = await api.patch("/sessions/s1/extend", json={"extend_by": 60}, headers=KEY)

    body = assert_error(response, 500, "internal_error")
    assert body["detail"] == "Internal server error"
    assert_hidden(response)
    assert_logged(logs, response)


@pytest.mark.parametrize(
    "refusal",
    [
        ExtendRefused("session_expired", "Session has expired"),
        ExtendRefused("ttl_limit_exceeded", "Total TTL would exceed max of 3600s"),
    ],
)
async def test_an_extend_refusal_is_a_400_with_its_code_and_message(
    api, factory, monkeypatch, refusal
):
    from tests.test_phased_units import live_session

    await commit(factory, machine("m1", "assigned", session_id="s1"), live_session("s1", "m1"))
    failing_pool_manager(monkeypatch, extend_session=refusal)

    response = await api.patch("/sessions/s1/extend", json={"extend_by": 60}, headers=KEY)

    body = assert_error(response, 400, refusal.code)
    assert body["detail"] == str(refusal)


async def test_extend_of_an_expired_session_answers_session_expired(api, factory):
    from tests.test_phased_units import live_session

    await commit(
        factory,
        machine("m1", "assigned", session_id="s1"),
        live_session("s1", "m1", expires_in=-5),
    )

    response = await api.patch("/sessions/s1/extend", json={"extend_by": 60}, headers=KEY)

    body = assert_error(response, 400, "session_expired")
    assert body["detail"] == "Session has expired"


# ---------------------------------------------------------------------------
# Admin machine actions
# ---------------------------------------------------------------------------


async def test_a_failed_admin_start_hides_the_fly_error(api, factory, logs):
    await commit(factory, machine("m1", "cold"))
    api.svc.start_machine.side_effect = RuntimeError(SECRET)

    response = await api.post("/api/ui/machines/m1/start", headers=ADMIN)

    body = assert_error(response, 502, "machine_start_failed")
    assert body["detail"] == (
        "Failed to start machine m1; it stays starting until the dead watcher "
        "reconciles it"
    )
    assert_hidden(response)
    record = assert_logged(logs, response)
    assert record.levelno == logging.ERROR
    assert (await row(factory, "m1")).pool == "starting"


async def test_admin_refusals_have_codes(api, factory):
    await commit(factory, machine("m1", "destroy_queue"))

    missing = await api.post("/api/ui/machines/nope/stop", headers=ADMIN)
    wrong = await api.post("/api/ui/machines/m1/stop", headers=ADMIN)
    detail = await api.get("/api/ui/machines/nope", headers=ADMIN)

    assert assert_error(missing, 404, "machine_not_found")["detail"] == "Machine not found"
    assert assert_error(detail, 404, "machine_not_found")["detail"] == "Machine not found"
    assert assert_error(wrong, 409, "wrong_state")["detail"] == (
        "Machine m1 is destroy_queue; this action needs one of assigned, hot"
    )


async def test_admin_start_while_paused_answers_pool_paused(api, factory):
    from app.db.models import PoolConfig

    await commit(factory, PoolConfig(id=1, paused=True), machine("m1", "cold"))

    response = await api.post("/api/ui/machines/m1/start", headers=ADMIN)

    assert_error(response, 503, "pool_paused")


# ---------------------------------------------------------------------------
# Unhandled exceptions
# ---------------------------------------------------------------------------


async def test_an_unhandled_exception_is_a_500_with_no_traceback_or_text(
    api, logs, monkeypatch
):
    async def broken(db):
        raise RuntimeError(SECRET)

    monkeypatch.setattr(ui, "count_machines_by_pool", broken)

    response = await api.get(
        "/api/ui/dashboard", headers={**ADMIN, "X-Request-ID": "trace-500"}
    )

    body = assert_error(response, 500, "internal_error")
    assert body == {
        "detail": "Internal server error",
        "code": "internal_error",
        "request_id": "trace-500",
    }
    assert "Traceback" not in response.text and "RuntimeError" not in response.text
    assert_hidden(response)
    # The 500 still passes through the other middleware.
    assert response.headers["strict-transport-security"] == HSTS_HEADER
    record = assert_logged(logs, response)
    assert record.levelno == logging.ERROR
    assert record.exc_info and record.exc_info[1].args == (SECRET,)
    assert record.request_id == "trace-500"


async def test_an_unhandled_exception_is_logged_once(api, logs, monkeypatch):
    async def broken(db):
        raise RuntimeError(SECRET)

    monkeypatch.setattr(ui, "count_machines_by_pool", broken)

    await api.get("/api/ui/dashboard", headers=ADMIN)

    assert sum(1 for r in logs.records if r.exc_info) == 1


async def test_the_pool_manager_missing_is_a_500_with_a_code(api, monkeypatch):
    monkeypatch.setattr(ui, "_pool_manager", None)

    response = await api.post("/api/ui/sessions/create", headers=ADMIN)

    body = assert_error(response, 500, "service_not_ready")
    assert body["detail"] == "Service not available"


# ---------------------------------------------------------------------------
# Request IDs
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("incoming", ["abc-123", "A" * 64, "0f6c1b2e-8a44-4d19-9c3e-5b7a0d21f8ac"])
async def test_a_safe_request_id_is_round_tripped(api, incoming):
    ok = await api.get("/health", headers={"X-Request-ID": incoming})
    error = await api.get("/sessions/none", headers={**KEY, "X-Request-ID": incoming})

    assert ok.headers["x-request-id"] == incoming
    assert error.headers["x-request-id"] == incoming
    assert error.json()["request_id"] == incoming


@pytest.mark.parametrize(
    "incoming",
    [
        "A" * 65,
        "has space",
        "semi;colon",
        "quote\"d",
        "under_score",
        "dot.ted",
        "é",
        "",
        "abc\t123",
    ],
)
async def test_an_unsafe_request_id_is_replaced(api, incoming):
    response = await api.get(
        "/sessions/none", headers=[("X-Request-ID", incoming.encode("latin-1")), *KEY.items()]
    )

    request_id = response.headers["x-request-id"]
    assert request_id != incoming
    assert UUID.fullmatch(request_id)
    assert response.json()["request_id"] == request_id
    assert incoming not in response.text or incoming == ""


async def test_a_request_without_an_id_gets_a_new_one_each_time(api):
    first = await api.get("/health")
    second = await api.get("/health")

    assert UUID.fullmatch(first.headers["x-request-id"])
    assert first.headers["x-request-id"] != second.headers["x-request-id"]


async def test_the_response_carries_one_request_id_header(api):
    response = await api.get("/health", headers={"X-Request-ID": "one"})

    assert response.headers.get_list("x-request-id") == ["one"]


async def test_every_log_record_of_a_request_carries_its_id(api, factory, logs):
    await commit(factory, machine("m1", "cold"))
    api.svc.start_machine.side_effect = RuntimeError("Fly refused")

    response = await api.post(
        "/sessions", json={"ttl": 300}, headers={**KEY, "X-Request-ID": "req-7"}
    )

    assert response.status_code == 503
    written = [r for r in logs.records if r.name.startswith("app.")]
    assert written and {r.request_id for r in written} == {"req-7"}


def test_records_outside_a_request_carry_a_dash():
    record = logging.getLogger("app.test").makeRecord(
        "app.test", logging.INFO, __file__, 1, "x", (), None
    )
    assert record.request_id == "-"


def test_accept_request_id():
    assert accept_request_id("abc") == "abc"
    assert accept_request_id(None) != accept_request_id(None)
    assert UUID.fullmatch(accept_request_id("a\nb"))


def test_describe_follows_the_cause_chain():
    try:
        try:
            raise ValueError("inner")
        except ValueError as e:
            raise RuntimeError("outer") from e
    except RuntimeError as e:
        assert describe(e) == "RuntimeError('outer') <- ValueError('inner')"


# ---------------------------------------------------------------------------
# Every error has the same shape
# ---------------------------------------------------------------------------


async def test_validation_errors_keep_fastapis_shape_with_code_and_request_id(api):
    response = await api.post(
        "/sessions",
        json={"ttl": "soon"},
        headers={**KEY, "X-Request-ID": "val-1"},
    )

    body = assert_error(response, 422, "validation_error")
    assert body["request_id"] == "val-1"
    (error,) = body["detail"]
    assert error["loc"] == ["body", "ttl"]
    assert error["type"] == "int_parsing"
    assert {"loc", "msg", "type"} <= set(error)


async def test_a_validation_error_on_the_query_has_the_same_shape(api):
    response = await api.get("/api/ui/analytics/costs?days=0", headers=ADMIN)

    body = assert_error(response, 422, "validation_error")
    assert body["detail"][0]["loc"] == ["query", "days"]


@pytest.mark.parametrize(
    "method, path, headers, status, code, detail",
    [
        ("GET", "/sessions/s1", {}, 401, "missing_credentials", "Missing authorization header"),
        ("GET", "/sessions/s1", {"Authorization": "Bearer no"}, 403, "invalid_api_key", "Invalid API key"),
        ("GET", "/api/ui/dashboard", {"Authorization": "Bearer no"}, 403, "invalid_admin_token", "Invalid admin token"),
        ("GET", "/sessions/s1", KEY, 404, "session_not_found", "Session not found"),
        ("DELETE", "/sessions/s1", KEY, 404, "session_not_found", "Session not found"),
        ("DELETE", "/api/ui/sessions/s1", ADMIN, 404, "session_not_found", "Session not found"),
        ("PUT", "/health", {}, 405, "method_not_allowed", "Method Not Allowed"),
    ],
)
async def test_framework_and_auth_errors_have_codes(
    api, method, path, headers, status, code, detail
):
    response = await api.request(method, path, headers=headers)

    assert assert_error(response, status, code)["detail"] == detail


async def test_internal_api_errors_keep_their_detail_object(api, monkeypatch):
    """The proxy reads detail.error; the code repeats it at the top level."""
    monkeypatch.setattr(settings, "internal_api_token", "internal")

    response = await api.get(
        "/internal/resolve/nope", headers={"Authorization": "Bearer internal"}
    )

    body = assert_error(response, 404, "session_not_found")
    assert body["detail"] == {"error": "session_not_found"}


async def test_internal_api_without_a_token_configured(api, monkeypatch):
    monkeypatch.setattr(settings, "internal_api_token", "")

    response = await api.get("/internal/resolve/nope", headers=ADMIN)

    assert_error(response, 503, "internal_token_not_configured")


async def test_success_responses_are_unchanged(api):
    response = await api.get("/health")

    assert response.json() == {"status": "ok", "version": "1.0.0"}


# ---------------------------------------------------------------------------
# An exception in a middleware layer: Starlette's last-resort handler
# ---------------------------------------------------------------------------


class _RaisingMiddleware:
    """Raises before the request reaches the app, like a failing HSTS or
    CORS layer would."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            raise RuntimeError(SECRET)
        await self.app(scope, receive, send)


def _app_failing_in_a_middleware():
    """The real app's layering, with a failing layer between the request ID
    (outside it) and the unhandled-error middleware (inside it)."""
    from fastapi import FastAPI

    from app.errors import (
        RequestIdMiddleware,
        UnhandledErrorMiddleware,
        install_error_handlers,
    )

    small = FastAPI()
    install_error_handlers(small)

    @small.get("/ping")
    async def ping():
        return {"ok": True}

    small.add_middleware(UnhandledErrorMiddleware)
    small.add_middleware(_RaisingMiddleware)
    small.add_middleware(RequestIdMiddleware)
    return small


async def _get(target, path, headers):
    # Starlette's ServerErrorMiddleware re-raises after sending its 500.
    transport = ASGITransport(app=target, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://t") as http:
        return await http.get(path, headers=headers)


@pytest.mark.parametrize("incoming", [None, "mw-1", "not safe!"])
async def test_a_middleware_failure_answers_with_the_requests_id(logs, incoming):
    headers = {"X-Request-ID": incoming} if incoming else {}

    response = await _get(_app_failing_in_a_middleware(), "/ping", headers)

    body = assert_error(response, 500, "internal_error")
    assert body["detail"] == "Internal server error"
    request_id = response.headers["x-request-id"]
    if incoming == "mw-1":
        assert request_id == "mw-1"
    else:
        assert UUID.fullmatch(request_id)
    assert_hidden(response)
    record = assert_logged(logs, response)
    assert record.levelno == logging.ERROR and record.exc_info


async def test_a_failure_in_the_real_apps_hsts_layer_answers_with_the_requests_id(
    logs, monkeypatch
):
    """The HSTS middleware is outside the unhandled-error middleware: an
    exception there reaches Starlette's own 500 handler."""
    import app.main as main

    class Unencodable(str):
        def encode(self, *args, **kwargs):
            raise RuntimeError(SECRET)

    monkeypatch.setattr(main, "HSTS_HEADER", Unencodable("max-age=1"))

    response = await _get(app, "/health", {"X-Request-ID": "hsts-1"})

    body = assert_error(response, 500, "internal_error")
    assert body["request_id"] == "hsts-1"
    assert_hidden(response)
    assert assert_logged(logs, response).request_id == "hsts-1"


# ---------------------------------------------------------------------------
# The cause of an error raised inside an except block is logged
# ---------------------------------------------------------------------------


class _LockWait(Exception):
    """What asyncpg raises for a lock wait that ran out."""

    sqlstate = "55P03"


async def test_the_resolve_lock_timeout_logs_its_cause(api, logs, monkeypatch):
    """``internal.py`` raises session_busy inside its ``except``, without
    ``from``: the exception it was handling is still the logged cause."""
    from app.routers import internal

    async def busy(db, session_id):
        raise _LockWait(SECRET)

    monkeypatch.setattr(settings, "internal_api_token", "internal")
    monkeypatch.setattr(internal, "_resolve", busy)

    response = await api.get(
        "/internal/resolve/s1", headers={"Authorization": "Bearer internal"}
    )

    body = assert_error(response, 503, "session_busy")
    assert body["detail"] == {"error": "session_busy"}
    assert_hidden(response)
    assert_logged(logs, response)


def _route_app(raiser):
    from fastapi import FastAPI

    from app.errors import RequestIdMiddleware, install_error_handlers

    small = FastAPI()
    install_error_handlers(small)
    small.get("/x")(raiser)
    small.add_middleware(RequestIdMiddleware)
    return small


async def test_a_cause_raised_without_from_is_logged(logs):
    from app.errors import ApiError

    async def raiser():
        try:
            raise RuntimeError(SECRET)
        except RuntimeError:
            raise ApiError(503, "busy", "Busy")

    response = await _get(_route_app(raiser), "/x", {})

    assert_error(response, 503, "busy")
    assert_hidden(response)
    assert_logged(logs, response)


async def test_a_suppressed_context_is_not_logged(logs):
    from app.errors import ApiError

    async def raiser():
        try:
            raise RuntimeError(SECRET)
        except RuntimeError:
            raise ApiError(503, "busy", "Busy") from None

    response = await _get(_route_app(raiser), "/x", {})

    assert_error(response, 503, "busy")
    assert not any(INTERNAL_URL in r.getMessage() for r in logs.records)
