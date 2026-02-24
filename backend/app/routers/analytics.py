"""Analytics routes (admin token auth)."""

from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends, Query
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import verify_admin_token
from app.db.engine import get_db
from app.db.models import Machine, Session
from app.models.api import CostAnalyticsResponse, SessionAnalyticsResponse

router = APIRouter(prefix="/api/ui/analytics", tags=["analytics"])


@router.get("/costs", response_model=CostAnalyticsResponse)
async def cost_analytics(
    days: int = Query(default=30, ge=1, le=365),
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    """Get cost analytics for the given period."""
    since = (datetime.now(timezone.utc) - timedelta(days=days)).replace(tzinfo=None)

    # Total cost and hot-time
    total_stmt = select(
        func.sum(Machine.cost_cents),
        func.count(Machine.id),
        func.sum(Machine.total_hot_seconds),
    ).where(
        Machine.destroyed_at.isnot(None),
        Machine.destroyed_at >= since,
        Machine.cost_cents.isnot(None),
    )
    result = await db.execute(total_stmt)
    row = result.one()
    total_cost = row[0] or 0
    machine_count = row[1] or 0
    total_hot_seconds = row[2] or 0
    avg_cost = total_cost / machine_count if machine_count > 0 else 0

    # Total session seconds (for utilization calculation)
    session_duration_stmt = select(
        func.sum(
            func.extract("epoch", Session.released_at)
            - func.extract("epoch", Session.started_at)
        )
    ).where(
        Session.released_at.isnot(None),
        Session.started_at.isnot(None),
        Session.created_at >= since,
    )
    session_result = await db.execute(session_duration_stmt)
    total_session_seconds = int(session_result.scalar() or 0)

    # Session count for per-session cost
    session_count_stmt = select(func.count(Session.id)).where(
        Session.created_at >= since
    )
    session_count_result = await db.execute(session_count_stmt)
    session_count = session_count_result.scalar() or 0

    utilization_pct = (
        (total_session_seconds / total_hot_seconds * 100)
        if total_hot_seconds > 0
        else 0
    )
    cost_per_session = total_cost / session_count if session_count > 0 else 0

    # Costs by day (using date truncation)
    daily_stmt = (
        select(
            func.date(Machine.destroyed_at).label("day"),
            func.sum(Machine.cost_cents).label("cost"),
            func.count(Machine.id).label("count"),
        )
        .where(
            Machine.destroyed_at.isnot(None),
            Machine.destroyed_at >= since,
            Machine.cost_cents.isnot(None),
        )
        .group_by(func.date(Machine.destroyed_at))
        .order_by(func.date(Machine.destroyed_at))
    )
    daily_result = await db.execute(daily_stmt)
    costs_by_day = [
        {"day": str(r.day), "cost_cents": r.cost, "machine_count": r.count}
        for r in daily_result.all()
    ]

    return CostAnalyticsResponse(
        total_cost_cents=total_cost,
        machine_count=machine_count,
        avg_cost_cents=avg_cost,
        total_hot_seconds=total_hot_seconds,
        total_session_seconds=total_session_seconds,
        utilization_pct=round(utilization_pct, 1),
        cost_per_session_cents=round(cost_per_session, 2),
        costs_by_day=costs_by_day,
    )


@router.get("/sessions", response_model=SessionAnalyticsResponse)
async def session_analytics(
    days: int = Query(default=30, ge=1, le=365),
    admin: str = Depends(verify_admin_token),
    db: AsyncSession = Depends(get_db),
):
    """Get session analytics for the given period."""
    since = (datetime.now(timezone.utc) - timedelta(days=days)).replace(tzinfo=None)

    # Total sessions
    total_stmt = select(func.count(Session.id)).where(
        Session.created_at >= since
    )
    total_result = await db.execute(total_stmt)
    total_sessions = total_result.scalar() or 0

    # Active sessions
    active_stmt = select(func.count(Session.id)).where(Session.status == "live")
    active_result = await db.execute(active_stmt)
    active_sessions = active_result.scalar() or 0

    # Average duration for completed sessions
    avg_stmt = select(
        func.avg(
            func.extract("epoch", Session.released_at)
            - func.extract("epoch", Session.started_at)
        )
    ).where(
        Session.released_at.isnot(None),
        Session.started_at.isnot(None),
        Session.created_at >= since,
    )
    avg_result = await db.execute(avg_stmt)
    avg_duration = avg_result.scalar() or 0

    # Sessions by day
    daily_stmt = (
        select(
            func.date(Session.created_at).label("day"),
            func.count(Session.id).label("count"),
        )
        .where(Session.created_at >= since)
        .group_by(func.date(Session.created_at))
        .order_by(func.date(Session.created_at))
    )
    daily_result = await db.execute(daily_stmt)
    sessions_by_day = [
        {"day": str(r.day), "count": r.count} for r in daily_result.all()
    ]

    return SessionAnalyticsResponse(
        total_sessions=total_sessions,
        active_sessions=active_sessions,
        avg_duration_seconds=avg_duration,
        sessions_by_day=sessions_by_day,
    )
