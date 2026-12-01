"""Internal API routes (proxy -> backend).

These routes are mounted on the same public app as everything else, so the
network is not a trust boundary: every request must carry the shared
internal token.
"""

import logging

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import verify_internal_token
from app.db.engine import get_db
from app.db.operations import db_utc_now, get_machine, get_session, is_expired

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/internal",
    tags=["internal"],
    dependencies=[Depends(verify_internal_token)],
)


@router.get("/resolve/{session_id}")
async def resolve_session(
    session_id: str,
    db: AsyncSession = Depends(get_db),
):
    """Resolve a session_id to a machine_id for the proxy.

    Returns machine_id only if the session is live AND its machine is
    currently assigned to this exact session. Machines are reused across
    sessions, so a stale session row must never route to a machine that
    has moved on to someone else.

    Returns 404 with an error code otherwise. `session_not_found` and
    `session_not_active` are final; `session_machine_unbound` is not.

    Expiry is final at `expires_at` (database clock): a live session past it
    is refused as `session_not_active` with status `expired`, whether or not
    the TTL enforcer has released it yet.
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

    if is_expired(session, await db_utc_now(db)):
        raise HTTPException(
            status_code=404,
            detail={
                "error": "session_not_active",
                "status": "expired",
            },
        )

    machine = (
        await get_machine(db, session.machine_id) if session.machine_id else None
    )
    if (
        machine is None
        or machine.pool != "assigned"
        or machine.session_id != session.id
    ):
        logger.warning(
            "Live session %s is not bound to machine %s; refusing to route",
            session.id,
            session.machine_id,
        )
        raise HTTPException(
            status_code=404,
            detail={"error": "session_machine_unbound"},
        )

    return {
        "machine_id": machine.id,
        "status": session.status,
    }
