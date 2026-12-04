"""Pydantic models for API requests and responses."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field


# --- Session models ---


class CreateSessionRequest(BaseModel):
    ttl: int = Field(default=600, ge=60, le=3600, description="Session TTL in seconds")
    region: str | None = Field(default=None, description="Preferred region")


class ExtendSessionRequest(BaseModel):
    extend_by: int = Field(ge=60, le=3600, description="Extend TTL by N seconds")


class SessionResponse(BaseModel):
    id: str
    status: str
    machine_id: str | None = None
    websocket_url: str | None = None
    viewer_url: str | None = None
    proxy_url: str | None = None
    ttl: int
    created_at: datetime
    started_at: datetime | None = None
    expires_at: datetime | None = None
    released_at: datetime | None = None
    release_reason: str | None = None

    model_config = {"from_attributes": True}


# --- Machine models ---


class MachineResponse(BaseModel):
    id: str
    pool: str
    fly_app: str
    region: str
    size: str
    image: str
    ip: str | None = None
    created_at: datetime
    destroyed_at: datetime | None = None
    session_id: str | None = None
    cost_cents: int | None = None
    total_hot_seconds: int = 0

    model_config = {"from_attributes": True}


# --- Pool models ---


class PoolStatusResponse(BaseModel):
    total: int = 0
    cold: int = 0
    starting: int = 0
    hot: int = 0
    assigned: int = 0
    stopping: int = 0
    destroy_queue: int = 0
    destroying: int = 0
    provisioning: int = 0
    paused: bool = False


class DashboardResponse(BaseModel):
    pool: PoolStatusResponse
    active_sessions: int = 0
    total_sessions_today: int = 0
    avg_boot_time_ms: float | None = None


# --- Event models ---


class PoolEventResponse(BaseModel):
    id: int
    event_type: str
    machine_id: str | None = None
    session_id: str | None = None
    details: str | None = None
    created_at: datetime

    model_config = {"from_attributes": True}


# --- Boot metric models ---


class BootMetricResponse(BaseModel):
    id: int
    machine_id: str
    region: str
    start_requested_at: datetime
    started_at: datetime | None = None
    health_ok_at: datetime | None = None
    total_ms: int | None = None
    created_at: datetime

    model_config = {"from_attributes": True}


# --- Analytics models ---


class CostAnalyticsResponse(BaseModel):
    total_cost_cents: int = 0
    machine_count: int = 0
    avg_cost_cents: float = 0
    total_hot_seconds: int = 0
    total_session_seconds: int = 0
    utilization_pct: float = 0  # session_seconds / hot_seconds
    cost_per_session_cents: float = 0
    costs_by_day: list[dict] = []


class SessionAnalyticsResponse(BaseModel):
    total_sessions: int = 0
    active_sessions: int = 0
    avg_duration_seconds: float = 0
    sessions_by_day: list[dict] = []


# --- Health ---


class HealthResponse(BaseModel):
    status: str = "ok"
    version: str = "1.0.0"


# --- Readiness (GET /ready, app/routers/ready.py) ---


class ReadyLease(BaseModel):
    holder: str | None = Field(description="Holder of the workers lease row; null when there is no row")
    expires_at: datetime | None = Field(
        description="When the row expires, by the database clock, in UTC; null when there is no row"
    )
    holder_is_this_instance: bool = Field(description="Whether the row names this instance")


class ReadyResponse(BaseModel):
    """``reason``, ``detail``, ``code`` and ``request_id`` are present only
    on a 503 (the error format of ``app.errors``); ``lease``, ``leading``
    and ``seconds_since_last_cycle`` only with the admin token."""

    status: Literal["ready", "not_ready"]
    reason: Literal["database"] | None = Field(default=None, description="Why not ready")
    detail: str | None = Field(default=None, description="What happened, for people")
    code: Literal["not_ready"] | None = Field(default=None, description="Stable error code")
    request_id: str | None = Field(
        default=None, description="This request's ID, as in the X-Request-ID header and the logs"
    )
    lease: ReadyLease | None = Field(
        default=None, description="The workers lease; null when it could not be read"
    )
    leading: bool | None = Field(default=None, description="Whether this instance leads now")
    seconds_since_last_cycle: dict[str, float | None] | None = Field(
        default=None,
        description="Per worker loop, seconds since its last completed cycle in this "
        "process; null if none has completed here",
    )
