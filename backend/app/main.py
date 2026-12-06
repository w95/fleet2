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
from app.db.engine import engine
from app.db.models import Base
from app.models.api import HealthResponse
from app.routers import analytics, internal, pool, sessions, ui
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

    # Create tables (in production, use Alembic migrations instead)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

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


# Serve frontend static files (SPA)
_static_dir = Path(__file__).parent.parent / "static"


def _safe_static_path(path: str) -> Path | None:
    """Map a request path to a file inside the static directory.

    Returns None for anything that is not a regular file strictly inside
    the static directory. The request path is attacker-controlled: "..",
    absolute paths and symlinks must never escape the static root.
    """
    try:
        root = _static_dir.resolve()
        candidate = (root / path).resolve()
        if candidate.is_relative_to(root) and candidate.is_file():
            return candidate
    except (OSError, ValueError):
        # e.g. embedded NUL byte or over-long path
        pass
    return None


if _static_dir.is_dir():
    app.mount("/assets", StaticFiles(directory=_static_dir / "assets"), name="static")

    @app.get("/{path:path}")
    async def serve_spa(request: Request, path: str):
        """Serve the SPA index.html for all non-API routes."""
        file_path = _safe_static_path(path)
        if file_path is not None:
            return FileResponse(file_path)
        return FileResponse(_static_dir / "index.html")
