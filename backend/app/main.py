"""FastAPI application entrypoint with lifespan management."""

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.config import settings
from app.db.engine import async_session_factory, dispose_within, engine
from app.models.api import HealthResponse
from app.routers import analytics, internal, pool, ready, sessions, ui
from app.services.browser_image import warn_if_browser_image_unpinned
from app.services.machine_service import MachineService
from app.services.pool_manager import PoolManager
from app.services.proxy_service import ProxyService
from app.services.session_service import SessionService
from app.workers.dead_watcher import dead_watcher_loop
from app.workers.destroy_processor import destroy_processor_loop
from app.workers.leader import LeaderLease
from app.workers.replenisher import replenisher_loop
from app.workers.ttl_enforcer import ttl_enforcer_loop

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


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
        for task in workers:
            task.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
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
)

# Tell browsers to use HTTPS for this host from now on. Browsers ignore this
# header on a plain-HTTP response, so sending it on every response is safe,
# whether or not Fly redirects plain HTTP (force_https in fly.toml).
HSTS_HEADER = "max-age=31536000"


@app.middleware("http")
async def strict_transport_security(request: Request, call_next):
    response = await call_next(request)
    response.headers.setdefault("Strict-Transport-Security", HSTS_HEADER)
    return response


# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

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
