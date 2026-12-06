"""FastAPI application entrypoint with lifespan management."""

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import Depends, FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.config import settings
from app.db.engine import async_session_factory, dispose_within, engine
from app.errors import (
    REQUEST_ID_HEADER,
    RequestIdMiddleware,
    UnhandledErrorMiddleware,
    install_error_handlers,
    install_log_record_request_id,
    reject_control_characters,
)
from app.models.api import HealthResponse
from app.routers import analytics, internal, pool, ready, sessions, ui
from app.services.browser_image import warn_if_browser_image_unpinned
from app.services.machine_service import MachineService
from app.services.pool_manager import PoolManager, drain_background
from app.services.proxy_service import ProxyService
from app.services.session_service import SessionService
from app.workers.dead_watcher import dead_watcher_loop
from app.workers.destroy_processor import destroy_processor_loop
from app.workers.leader import LeaderLease
from app.workers.replenisher import replenisher_loop
from app.workers.ttl_enforcer import ttl_enforcer_loop

# Every record carries the ID of the request it was written for ("-" outside
# one), so a client's request ID finds the error and everything logged on
# the way to it.
install_log_record_request_id()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s [%(request_id)s]: %(message)s",
)
logger = logging.getLogger(__name__)

# How long shutdown waits for cancelled workers to finish. Counted in
# fly.toml's kill_timeout (tests/test_shutdown.py checks the sum).
WORKER_JOIN_SECONDS = 10.0

# At shutdown, how long the lifespan waits for session creation's
# background clean-ups (``pool_manager.drain_background``) before it closes
# the HTTP client and the engine they use, cancelling any still running: in
# all, about one attempt to end a session committed for nobody
# (``pool_manager.ORPHAN_ATTEMPT_SECONDS``). A machine stop cut off then is
# recovered by the dead watcher; a session not ended stays live until its
# TTL. Runs alongside the workers' join, so the shutdown takes the longer of
# the two (tests/test_shutdown.py checks fly.toml's kill_timeout).
CREATION_CLEANUP_SECONDS = 15.0


async def cancel_and_join(tasks: list[asyncio.Task], timeout: float) -> None:
    """Cancel ``tasks`` and wait at most ``timeout`` seconds for them.

    Bounded: a worker stuck closing a session on a dead connection
    (SQLAlchemy shields that close from cancellation) would otherwise hold
    shutdown until Fly kills the process. Stragglers are logged and left."""
    for task in tasks:
        task.cancel()
    if not tasks:
        return
    _, stuck = await asyncio.wait(tasks, timeout=timeout)
    for task in stuck:
        logger.warning(
            f"Worker {task.get_name()} did not stop within {timeout}s of being "
            f"cancelled; shutting down without it"
        )


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan: startup and shutdown.

    Shutdown runs in ``finally``, so it also runs when startup fails part-way
    or an exception is thrown through the lifespan: worker cycles stop being
    admitted, the workers are cancelled and joined, and the lease is released
    if this process still holds it.
    """
    logger.info("Starting Fleet control plane...")

    if not settings.session_routing_configured:
        logger.error(
            "BROWSER_PROXY_DOMAIN is not set: session creation is disabled "
            "until it is configured"
        )

    # The schema comes from the migrations (python -m app.db.migrate), which
    # Fly runs as the release command before this version starts.

    # Initialize HTTP client
    http_client = httpx.AsyncClient()

    # Initialize services
    machine_svc = MachineService(http_client=http_client)
    session_svc = SessionService(http_client=http_client)
    proxy_svc = ProxyService(machine_svc=machine_svc)
    pool_mgr = PoolManager(machine_svc, session_svc, proxy_svc)

    # Inject services into routers
    sessions.set_pool_manager(pool_mgr)
    ui.set_services(machine_svc, pool_mgr)

    # Store on app state
    app.state.http_client = http_client
    app.state.machine_svc = machine_svc
    app.state.session_svc = session_svc
    app.state.proxy_svc = proxy_svc
    app.state.pool_mgr = pool_mgr

    # Worker leadership: only the process holding the lease runs worker
    # cycles; every instance serves the API.
    lease = LeaderLease()
    app.state.worker_lease = lease
    workers: list[asyncio.Task] = []
    try:
        # Advisory: warns when new machines would get an image that is not
        # pinned by digest. In the background, so a slow database cannot delay
        # startup; in the task list, so shutdown cancels it like the workers.
        workers.append(
            asyncio.create_task(
                warn_if_browser_image_unpinned(async_session_factory),
                name="browser_image_check",
            )
        )

        # The first attempt is made here (bounded, never raises), so a lone
        # instance leads from the start.
        await lease.start()

        # Each worker idles while this process does not lead. Each task is
        # added to the list as soon as it exists, so shutdown cancels it
        # whatever happens next.
        workers.append(
            asyncio.create_task(
                ttl_enforcer_loop(machine_svc, session_svc, proxy_svc, leadership=lease),
                name="ttl_enforcer",
            )
        )
        workers.append(
            asyncio.create_task(
                replenisher_loop(machine_svc, leadership=lease), name="replenisher"
            )
        )
        workers.append(
            asyncio.create_task(
                destroy_processor_loop(machine_svc, leadership=lease),
                name="destroy_processor",
            )
        )
        workers.append(
            asyncio.create_task(
                dead_watcher_loop(machine_svc, leadership=lease), name="dead_watcher"
            )
        )
        logger.info(
            f"Background workers started (worker lease holder ID {lease.holder})"
        )

        yield
    finally:
        # Stop admitting worker cycles, cancel and join the workers, then
        # release the lease if this process still holds it.
        logger.info("Shutting down Fleet control plane...")
        lease.stop_admitting()
        # The creations' clean-ups (a request the drain cut off may just have
        # started one) finish, or are cancelled, while the workers are
        # joined, and before the HTTP client and the engine are closed.
        # The workers are cancelled at once (cancel_and_join cancels before
        # its first wait), so none begins a step after shutdown started.
        draining = asyncio.ensure_future(drain_background(CREATION_CLEANUP_SECONDS))
        await cancel_and_join(workers, WORKER_JOIN_SECONDS)
        await draining
        await lease.stop()

        await http_client.aclose()
        # Bounded: a pooled connection whose server is gone but whose socket
        # never closes would otherwise hold shutdown for ever.
        await dispose_within(engine)
        logger.info("Shutdown complete")


app = FastAPI(
    title="Fleet Control Plane",
    description="Managed pool of Steel Browser instances on Fly.io",
    version="1.0.0",
    lifespan=lifespan,
    dependencies=[Depends(reject_control_characters)],
)

# Tell browsers to use HTTPS for this host from now on. Browsers ignore this
# header on a plain-HTTP response, so sending it on every response is safe,
# whether or not Fly redirects plain HTTP (force_https in fly.toml).
HSTS_HEADER = "max-age=31536000"


class StrictTransportSecurityMiddleware:
    """Adds ``Strict-Transport-Security`` to every HTTP response that has
    none.

    A plain ASGI middleware, not ``app.middleware("http")``: Starlette's
    ``BaseHTTPMiddleware`` wraps the request's ``receive`` in a task group,
    which makes ``request.is_disconnected()`` answer False for ever
    (its non-blocking check is cancelled at the task group's first
    checkpoint), and session creation relies on that check to leave no
    session for a client that has gone."""

    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        # Encoded before the request reaches the app, so a value that cannot
        # be sent fails here, outside the unhandled-error middleware.
        value = HSTS_HEADER.encode("latin-1")

        async def send_with_hsts(message) -> None:
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                if not any(k.lower() == b"strict-transport-security" for k, _ in headers):
                    headers.append((b"strict-transport-security", value))
                message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, send_with_hsts)


# What a cross-origin page needs to call the API: its methods, the bearer
# token and a JSON body, and the request ID both ways.
CORS_METHODS = ["GET", "POST", "PATCH", "DELETE"]
CORS_HEADERS = ["Authorization", "Content-Type", REQUEST_ID_HEADER]


def install_cors(app: FastAPI, origins: list[str]) -> bool:
    """Allow cross-origin browser calls from ``origins`` only; with none,
    install nothing, so browsers enforce the same-origin policy.

    None is the default: the dashboard is served from this origin, the Vite
    dev server proxies the API to it, and the public API is called from
    servers. Credentials (cookies, HTTP auth) are never allowed: the API
    authenticates with a bearer token the calling page sends itself.
    Returns whether the middleware was installed.
    """
    if not origins:
        return False
    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials=False,
        allow_methods=CORS_METHODS,
        allow_headers=CORS_HEADERS,
        expose_headers=[REQUEST_ID_HEADER],
    )
    return True


# Middleware, innermost first: each one added wraps everything added before.
# Unhandled exceptions become a 500 innermost, so that response still gets
# CORS, HSTS and the request ID on the way out; the request ID is outermost,
# so every response carries it, a CORS preflight's included.
install_error_handlers(app)
app.add_middleware(UnhandledErrorMiddleware)
install_cors(app, settings.cors_origin_list)
app.add_middleware(StrictTransportSecurityMiddleware)
app.add_middleware(RequestIdMiddleware)

# Routes
app.include_router(sessions.router)
app.include_router(pool.router)
app.include_router(ui.router)
app.include_router(analytics.router)
app.include_router(internal.router)


# Liveness, and Fly's routing check (fly.toml): never touches the database,
# so a database outage does not take every instance out of routing.
@app.get("/health", response_model=HealthResponse)
async def health():
    """Health check endpoint."""
    return HealthResponse(status="ok", version="1.0.0")


# Readiness: whether this instance can use the database now (bounded), and
# for the admin, the worker lease and the workers' last cycles.
app.include_router(ready.router)


# The dashboard bundle. The image builds it into /app/static. A checkout has
# none: in development the Vite dev server serves the dashboard
# (`make dev-frontend`) and this process serves the API only.
STATIC_DIR = Path(__file__).parent.parent / "static"


def _safe_static_path(static_dir: Path, path: str) -> Path | None:
    """Map a request path to a file inside the static directory.

    Returns None for anything that is not a regular file strictly inside
    the static directory. The request path is attacker-controlled: "..",
    absolute paths and symlinks must never escape the static root.
    """
    try:
        root = static_dir.resolve()
        candidate = (root / path).resolve()
        if candidate.is_relative_to(root) and candidate.is_file():
            return candidate
    except (OSError, ValueError):
        # e.g. embedded NUL byte or over-long path
        pass
    return None


def mount_spa(app: FastAPI, static_dir: Path) -> bool:
    """Serve the dashboard bundle in static_dir: /assets and the SPA routes.

    Call it after every API router is included: the SPA route matches any
    path. Files inside static_dir are served as they are; any other path
    gets index.html, for client-side routing. Mounts nothing and returns
    False when static_dir is not a directory.
    """
    if not static_dir.is_dir():
        return False

    app.mount("/assets", StaticFiles(directory=static_dir / "assets"), name="static")

    @app.get("/{path:path}")
    async def serve_spa(request: Request, path: str):
        """Serve the SPA index.html for all non-API routes."""
        file_path = _safe_static_path(static_dir, path)
        if file_path is not None:
            return FileResponse(file_path)
        return FileResponse(static_dir / "index.html")

    return True


if not mount_spa(app, STATIC_DIR):
    logger.info("No dashboard bundle at %s: serving the API only", STATIC_DIR)
