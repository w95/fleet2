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
from app.db.engine import async_session_factory, engine
from app.models.api import HealthResponse
from app.routers import analytics, internal, pool, sessions, ui
from app.services.browser_image import warn_if_browser_image_unpinned
from app.services.machine_service import MachineService
from app.services.pool_manager import PoolManager
from app.services.proxy_service import ProxyService
from app.services.session_service import SessionService
from app.workers.dead_watcher import dead_watcher_loop
from app.workers.destroy_processor import destroy_processor_loop
from app.workers.replenisher import replenisher_loop
from app.workers.ttl_enforcer import ttl_enforcer_loop

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

# Background task references
_background_tasks: list[asyncio.Task] = []


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan: startup and shutdown."""
    logger.info("Starting Fleet control plane...")

    if not settings.session_routing_configured:
        logger.error(
            "BROWSER_PROXY_DOMAIN is not set: session creation is disabled "
            "until it is configured"
        )

    # The schema comes from the migrations (python -m app.db.migrate), which
    # Fly runs as the release command before this version starts.

    # Advisory: warns when new machines would get an image that is not pinned
    # by digest. In the background, so a slow database cannot delay startup.
    _background_tasks.append(
        asyncio.create_task(
            warn_if_browser_image_unpinned(async_session_factory),
            name="browser_image_check",
        )
    )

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

    # Start background workers
    _background_tasks.extend(
        [
            asyncio.create_task(
                ttl_enforcer_loop(machine_svc, session_svc, proxy_svc),
                name="ttl_enforcer",
            ),
            asyncio.create_task(
                replenisher_loop(machine_svc), name="replenisher"
            ),
            asyncio.create_task(
                destroy_processor_loop(machine_svc), name="destroy_processor"
            ),
            asyncio.create_task(
                dead_watcher_loop(machine_svc), name="dead_watcher"
            ),
        ]
    )
    logger.info("Background workers started")

    yield

    # Shutdown
    logger.info("Shutting down Fleet control plane...")
    for task in _background_tasks:
        task.cancel()
    await asyncio.gather(*_background_tasks, return_exceptions=True)
    _background_tasks.clear()

    await http_client.aclose()
    await engine.dispose()
    logger.info("Shutdown complete")


app = FastAPI(
    title="Fleet Control Plane",
    description="Managed pool of Steel Browser instances on Fly.io",
    version="1.0.0",
    lifespan=lifespan,
)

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


@app.get("/health", response_model=HealthResponse)
async def health():
    """Health check endpoint."""
    return HealthResponse(status="ok", version="1.0.0")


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
