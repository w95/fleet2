"""Session API routes (public, API key auth)."""

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import verify_api_key
from app.db.engine import get_db
from app.db.models import Session
from app.db.operations import get_session
from app.models.api import (
    CreateSessionRequest,
    ExtendSessionRequest,
    SessionResponse,
)
from app.services.pool_manager import PoolManager

router = APIRouter(prefix="/sessions", tags=["sessions"])

# PoolManager is injected via app state in main.py
_pool_manager: PoolManager | None = None


def set_pool_manager(pm: PoolManager) -> None:
    global _pool_manager
    _pool_manager = pm


def get_pool_manager() -> PoolManager:
    if _pool_manager is None:
        raise RuntimeError("PoolManager not initialized")
    return _pool_manager


async def get_owned_session(
    db: AsyncSession, session_id: str, api_key: str
) -> Session:
    """Load a session and require that it belongs to the calling API key.

    Sessions owned by another key are reported as 404, same as a missing
    session, so callers cannot probe which session IDs exist.
    """
    session = await get_session(db, session_id)
    if session is None or not session.api_key or session.api_key != api_key:
        raise HTTPException(status_code=404, detail="Session not found")
    return session


@router.post("", response_model=dict)
async def create_session(
    req: CreateSessionRequest,
    api_key: str = Depends(verify_api_key),
    db: AsyncSession = Depends(get_db),
):
    """Create a new browser session."""
    pm = get_pool_manager()
    try:
        result = await pm.create_session(
            db, ttl=req.ttl, api_key=api_key, region=req.region
        )
        return result
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(
            status_code=502,
            detail=f"Failed to create session: [{type(e).__name__}] {e}",
        )


@router.delete("/{session_id}")
async def release_session(
    session_id: str,
    api_key: str = Depends(verify_api_key),
    db: AsyncSession = Depends(get_db),
):
    """Release/end a session."""
    pm = get_pool_manager()
    await get_owned_session(db, session_id, api_key)
    await pm.release_session(db, session_id, reason="user_release")
    return {"status": "released"}


@router.patch("/{session_id}/extend")
async def extend_session(
    session_id: str,
    req: ExtendSessionRequest,
    api_key: str = Depends(verify_api_key),
    db: AsyncSession = Depends(get_db),
):
    """Extend a session's TTL."""
    pm = get_pool_manager()
    await get_owned_session(db, session_id, api_key)
    try:
        result = await pm.extend_session(db, session_id, req.extend_by)
        return result
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.get("/{session_id}", response_model=SessionResponse)
async def get_session_details(
    session_id: str,
    api_key: str = Depends(verify_api_key),
    db: AsyncSession = Depends(get_db),
):
    """Get session details."""
    return await get_owned_session(db, session_id, api_key)
