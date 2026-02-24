"""Internal API routes (proxy -> backend, no external auth)."""

import logging

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.engine import get_db
from app.db.operations import get_session

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/internal", tags=["internal"])


@router.get("/resolve/{session_id}")
async def resolve_session(
    session_id: str,
    db: AsyncSession = Depends(get_db),
):
    """Resolve a session_id to a machine_id for the proxy.

    Returns machine_id if session is live.
    Returns 404 with status info if session is not active.
    """
    session = await get_session(db, session_id)

    if not session:
        raise HTTPException(
            status_code=404,
            detail={"error": "session_not_found"},
        )

    if session.status != "live":
        raise HTTPException(
            status_code=404,
            detail={
                "error": "session_not_active",
                "status": session.status,
            },
        )

    if not session.machine_id:
        raise HTTPException(
            status_code=404,
            detail={"error": "session_no_machine"},
        )

    return {
        "machine_id": session.machine_id,
        "status": session.status,
    }
