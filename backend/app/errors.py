"""Error responses and request IDs.

Every error response has the same body::

    {"detail": "...", "code": "...", "request_id": "..."}

``detail`` is the human message clients already read; it says what happened
(the outcome), never why internally. Exception text is never put in it: a
Fly API body, a database error or an httpx error can carry internal URLs
(``http://_api.internal:4280``), private IPv6 addresses and hostnames.
``code`` is stable and machine-readable. ``request_id`` matches the
``X-Request-ID`` response header and the log lines written while the
request was served, which is where the full exception detail goes, so an
operator can go from a client's report to the cause.

Request validation errors (422) keep FastAPI's ``detail`` list, with
``code`` and ``request_id`` added.
"""

import logging
import re
import uuid
from contextvars import ContextVar

from fastapi import Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

logger = logging.getLogger(__name__)

REQUEST_ID_HEADER = "X-Request-ID"

# An incoming request ID is echoed in a response header and written to the
# logs, so only a short, plain value is taken as it is: anything else (a
# newline, quotes, a megabyte) could forge log lines or bloat them. A value
# that does not match is replaced, not rejected.
_SAFE_REQUEST_ID = re.compile(r"[A-Za-z0-9-]{1,64}")

# The ID of the request being served, for log records and error bodies. Set
# by RequestIdMiddleware; None outside a request (workers, startup).
request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)

# Where RequestIdMiddleware also keeps the ID: in the request's scope state,
# which outlives its context. Starlette runs the last-resort 500 handler
# outside every app middleware, after RequestIdMiddleware has reset the
# context variable; the scope is the one thing it still shares with them.
SCOPE_STATE_KEY = "request_id"

INTERNAL_ERROR = "internal_error"
VALIDATION_ERROR = "validation_error"

# The code of an error raised without one: FastAPI's and Starlette's own
# (an unknown route, a wrong method) and any plain HTTPException.
STATUS_CODES = {
    400: "bad_request",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    405: "method_not_allowed",
    409: "conflict",
    413: "payload_too_large",
    422: VALIDATION_ERROR,
    429: "too_many_requests",
    500: INTERNAL_ERROR,
    502: "bad_gateway",
    503: "service_unavailable",
    504: "gateway_timeout",
}


class ApiError(StarletteHTTPException):
    """An HTTP error with a stable ``code``.

    ``detail`` goes to the client as it is: write it from what happened,
    never from an exception's text. Raise it ``from`` the exception that
    caused it; the handler logs that exception, in full, with the request ID.
    """

    def __init__(
        self,
        status_code: int,
        code: str,
        detail,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(status_code=status_code, detail=detail, headers=headers)
        self.code = code


def reject_control_characters(request: Request) -> None:
    """Answer a path ID with a control character as an unknown ID.

    No session or machine ID contains one, and Postgres cannot store a NUL
    byte in a text value at all: asyncpg refuses it, which used to reach the
    client as a 500. Installed as an app-wide dependency, so it runs for
    every route once its path parameters are known."""
    for value in request.path_params.values():
        if isinstance(value, str) and any(ord(c) < 0x20 or ord(c) == 0x7F for c in value):
            raise ApiError(404, "not_found", "Not Found")


def new_request_id() -> str:
    return str(uuid.uuid4())


def accept_request_id(value: str | None) -> str:
    """The incoming value if it is short and safe, else a new ID."""
    if value is not None and _SAFE_REQUEST_ID.fullmatch(value):
        return value
    return new_request_id()


def current_request_id() -> str | None:
    return request_id_var.get()


def error_body(detail, code: str, request_id: str | None = None) -> dict:
    return {
        "detail": detail,
        "code": code,
        "request_id": request_id or current_request_id() or new_request_id(),
    }


def cause_of(exc: BaseException) -> BaseException | None:
    """What led to ``exc``: its explicit cause (``raise ... from e``), else
    the exception being handled when it was raised (a bare ``raise`` inside
    an ``except``), unless that was suppressed (``from None``)."""
    if exc.__cause__ is not None:
        return exc.__cause__
    if exc.__suppress_context__:
        return None
    return exc.__context__


def describe(exc: BaseException) -> str:
    """One line naming an exception and everything that caused it, for the
    logs only: ``StartFailed('...') <- FlyCallFailed("ConnectError('...')")``."""
    parts = []
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        parts.append(repr(current))
        current = cause_of(current)
    return " <- ".join(parts)


def _code_of(exc: StarletteHTTPException) -> str:
    if isinstance(exc, ApiError):
        return exc.code
    # The internal API's answers carry their code as detail["error"], where
    # the proxy reads it.
    if isinstance(exc.detail, dict) and isinstance(exc.detail.get("error"), str):
        return exc.detail["error"]
    return STATUS_CODES.get(exc.status_code, "error")


def _log_error(
    request: Request, status: int, code: str, cause: BaseException | None
) -> None:
    """The log line for one error response. The request ID is on the record
    (``request_id``, see install_log_record_request_id)."""
    where = f"{request.method} {request.url.path}"
    level = logging.WARNING if status >= 500 else logging.INFO
    if cause is None:
        logger.log(level, "%s answered %d %s", where, status, code)
        return
    # The cause's text is the detail the client no longer sees, so it is
    # always logged. A 4xx or a 503 is a refusal the code anticipated (a
    # wrong state, a paused pool, a lock wait that ran out), and a 504 a
    # deadline that ran out: one line. Any other 5xx is a failure: with its
    # traceback.
    failure = status >= 500 and status not in (503, 504)
    logger.log(
        logging.ERROR if failure else level,
        "%s answered %d %s: %s",
        where,
        status,
        code,
        describe(cause),
        exc_info=cause if failure else None,
    )


async def http_error_handler(
    request: Request, exc: StarletteHTTPException
) -> Response:
    """Every HTTPException, ours and the framework's: the same body, with
    ``detail`` passed through unchanged (a string, or the internal API's
    ``{"error": ...}`` object)."""
    code = _code_of(exc)
    _log_error(request, exc.status_code, code, cause_of(exc))
    headers = getattr(exc, "headers", None)
    if exc.status_code < 200 or exc.status_code in (204, 205, 304):
        return Response(status_code=exc.status_code, headers=headers)
    return JSONResponse(
        error_body(exc.detail, code), status_code=exc.status_code, headers=headers
    )


async def validation_error_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    """FastAPI's 422, unchanged but for ``code`` and ``request_id``. Logged
    without its errors: they echo the request's input."""
    _log_error(request, 422, VALIDATION_ERROR, None)
    return JSONResponse(
        error_body(jsonable_encoder(exc.errors()), VALIDATION_ERROR), status_code=422
    )


def internal_error_response(request_id: str | None = None) -> JSONResponse:
    return JSONResponse(
        error_body("Internal server error", INTERNAL_ERROR, request_id),
        status_code=500,
    )


def _log_unhandled(scope: Scope, exc: BaseException) -> None:
    logger.error(
        "%s %s answered 500 %s: %s",
        scope.get("method", "?"),
        scope.get("path", "?"),
        INTERNAL_ERROR,
        describe(exc),
        exc_info=exc,
    )


async def unhandled_error_handler(request: Request, exc: Exception) -> Response:
    """Backstop in ServerErrorMiddleware, for an exception raised outside
    UnhandledErrorMiddleware (in a middleware wrapped around it: HSTS, CORS,
    the request ID's own).

    It runs outside RequestIdMiddleware, so neither the context variable nor
    the header that middleware adds reaches it: the ID is read back from the
    scope (a new one if the exception came before it was assigned), set for
    the log line, and put in the header here.
    """
    request_id = request.scope.get("state", {}).get(SCOPE_STATE_KEY) or new_request_id()
    token = request_id_var.set(request_id)
    try:
        _log_unhandled(request.scope, exc)
    finally:
        request_id_var.reset(token)
    response = internal_error_response(request_id)
    response.headers[REQUEST_ID_HEADER] = request_id
    return response


class RequestIdMiddleware:
    """Gives every HTTP request an ID and echoes it as ``X-Request-ID``.

    Outermost of the app's middleware, so every response carries the header,
    CORS preflights and 500s included, and every log line written while the
    request is served carries the ID.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        incoming = None
        for name, value in scope.get("headers", []):
            if name == b"x-request-id":
                incoming = value.decode("latin-1")
                break
        request_id = accept_request_id(incoming)
        scope.setdefault("state", {})[SCOPE_STATE_KEY] = request_id

        async def send_with_id(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = [
                    (k, v)
                    for k, v in message.get("headers", [])
                    if k.lower() != b"x-request-id"
                ]
                headers.append((b"x-request-id", request_id.encode("latin-1")))
                message = {**message, "headers": headers}
            await send(message)

        token = request_id_var.set(request_id)
        try:
            await self.app(scope, receive, send_with_id)
        finally:
            request_id_var.reset(token)


class UnhandledErrorMiddleware:
    """Turns an exception no handler took into a 500 ``internal_error``.

    Innermost of the app's middleware, so the 500 passes back out through
    the others and gets their headers (HSTS, CORS, the request ID), and the
    exception is logged once, here, with the request ID. Starlette's own
    handler for this sits outside all of them and re-raises to the server,
    which would log it a second time, without the ID.

    A response already started cannot be replaced: the exception is
    re-raised, as before.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        started = False

        async def tracking_send(message: Message) -> None:
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
            await send(message)

        try:
            await self.app(scope, receive, tracking_send)
        except Exception as exc:
            if started:
                raise
            _log_unhandled(scope, exc)
            await internal_error_response()(scope, receive, send)


def install_log_record_request_id() -> None:
    """Put the current request ID on every log record as ``request_id``
    (``-`` outside a request), so a log format can print it."""
    previous = logging.getLogRecordFactory()
    if getattr(previous, "adds_request_id", False):
        return

    def factory(*args, **kwargs):
        record = previous(*args, **kwargs)
        record.request_id = request_id_var.get() or "-"
        return record

    factory.adds_request_id = True
    logging.setLogRecordFactory(factory)


def install_error_handlers(app) -> None:
    """The exception handlers. The two middlewares are added with the app's
    others, in its middleware order."""
    app.add_exception_handler(StarletteHTTPException, http_error_handler)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    app.add_exception_handler(Exception, unhandled_error_handler)
