"""Session API routes (public, API key auth)."""

from fastapi import APIRouter, Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import verify_api_key
from app.db.engine import get_db
from app.db.models import Session
from app.db.operations import get_session
from app.errors import ApiError
from app.models.api import (
    CreateSessionRequest,
    ExtendSessionRequest,
    SessionResponse,
)
from app.services.machine_flows import PoolPaused
from app.services.pool_manager import (
    ALREADY_ENDED,
    NOT_FOUND,
    AllocationFailed,
    ClientGone,
    CreateTimedOut,
    ExtendRefused,
    LockBusy,
    NoMachines,
    PoolManager,
    ReleaseResult,
    RoutingNotConfigured,
)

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
        raise session_not_found()
    return session


def session_not_found() -> ApiError:
    return ApiError(404, "session_not_found", "Session not found")


def lock_timeout(e: LockBusy) -> ApiError:
    """503 for a lock wait that ran out. LockBusy's messages are written for
    the client (they say what was and was not changed), so they are kept."""
    return ApiError(503, "lock_timeout", str(e))


# Session creation's refusals: (status, code), with the exception's message
# as the detail. Each of these messages is a fixed text written for the
# client (AllocationFailed's says what became of the session), never an
# exception's text.
_CREATE_REFUSALS = {
    RoutingNotConfigured: (503, "session_routing_not_configured"),
    PoolPaused: (503, "pool_paused"),
    NoMachines: (503, "pool_exhausted"),
    LockBusy: (503, "lock_timeout"),
    AllocationFailed: (502, "allocation_failed"),
    # Past CREATE_DEADLINE_SECONDS: the server gave up waiting on what it
    # depends on (the database, Fly), unlike the 503s above, which are
    # refusals answered at once with nothing changed.
    CreateTimedOut: (504, "session_create_timeout"),
    # The client disconnected: nobody reads this answer, it is for the log
    # line (499, as the proxy records a client that went away).
    ClientGone: (499, "client_gone"),
}

CREATE_FAILED = "Failed to create session"


def create_session_error(e: Exception) -> ApiError:
    """The answer to a session creation that raised ``e``, for the public
    and the admin route. Anything unexpected (a database error, say) is a
    502 that says only that creation failed: its text can name internal
    hosts and addresses. The handler logs it in full."""
    for kind, (status, code) in _CREATE_REFUSALS.items():
        if isinstance(e, kind):
            detail = str(e)
            if kind is AllocationFailed:
                detail = f"{CREATE_FAILED}: {detail}"
            return ApiError(status, code, detail)
    return ApiError(502, "session_create_failed", CREATE_FAILED)


def release_response(result: ReleaseResult) -> dict:
    """The answer to a release. The session is reported released whether
    or not its machine's stop was confirmed within the release's limit;
    ``stop_confirmed`` says which: true once Fly reported the machine
    stopped (every connection to it is closed), false when the limit was
    reached first or the machine was taken over (the dead watcher finishes
    the stop; the proxy closes open connections at its next re-check), null
    when the session's machine was no longer bound to it, so no stop was
    sent. Added after ``status``: clients that read only ``status`` see no
    change."""
    if result.outcome == ALREADY_ENDED:
        return {"status": "already_ended", "session_status": result.status}
    return {"status": "released", "stop_confirmed": result.stop_confirmed}


@router.post("", response_model=dict)
async def create_session(
    req: CreateSessionRequest,
    request: Request,
    api_key: str = Depends(verify_api_key),
):
    """Create a new browser session. Committed before the response; uses no
    request transaction, so nothing is held during the Fly calls. Bounded by
    ``CREATE_DEADLINE_SECONDS`` (504 past it); a client that disconnects
    before the session is handed out leaves no live session."""
    pm = get_pool_manager()
    try:
        return await pm.create_session(
            ttl=req.ttl,
            api_key=api_key,
            region=req.region,
            is_disconnected=request.is_disconnected,
        )
    except Exception as e:
        raise create_session_error(e) from e


@router.delete("/{session_id}")
async def release_session(
    session_id: str,
    api_key: str = Depends(verify_api_key),
    db: AsyncSession = Depends(get_db),
):
    """Release a session synchronously: returns once its machine is
    confirmed stopped, the stop retried if it fails or is not confirmed, or
    when the release's limit is reached (``stop_confirmed`` false; the
    machine then stays ``stopping`` for the dead watcher). Takes roughly 5
    to 15 seconds, and never more than 45 after the session is ended."""
    pm = get_pool_manager()
    await get_owned_session(db, session_id, api_key)
    # End the read's transaction: no connection is held during the release.
    await db.rollback()
    try:
        result = await pm.release_session(session_id, reason="user_release")
    except LockBusy as e:
        raise lock_timeout(e) from e
    if result.outcome == NOT_FOUND:
        raise session_not_found()
    return release_response(result)


@router.patch("/{session_id}/extend")
async def extend_session(
    session_id: str,
    req: ExtendSessionRequest,
    api_key: str = Depends(verify_api_key),
    db: AsyncSession = Depends(get_db),
):
    """Extend a session's TTL. A session past ``expires_at`` cannot be
    extended."""
    pm = get_pool_manager()
    await get_owned_session(db, session_id, api_key)
    await db.rollback()
    try:
        return await pm.extend_session(session_id, req.extend_by)
    except LockBusy as e:
        raise lock_timeout(e) from e
    except ExtendRefused as e:
        # Its messages are fixed texts for the client. Any other ValueError
        # is unexpected: a 500, its text logged, not sent.
        raise ApiError(400, e.code, str(e)) from e


@router.get("/{session_id}", response_model=SessionResponse)
async def get_session_details(
    session_id: str,
    api_key: str = Depends(verify_api_key),
    db: AsyncSession = Depends(get_db),
):
    """Get session details."""
    return await get_owned_session(db, session_id, api_key)
