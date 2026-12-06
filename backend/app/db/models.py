"""SQLAlchemy ORM models."""

from datetime import datetime

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
    func,
    text,
)
from sqlalchemy.orm import DeclarativeBase, relationship


class Base(DeclarativeBase):
    pass


class PoolConfig(Base):
    __tablename__ = "pool_config"

    id = Column(Integer, primary_key=True, default=1)
    desired_pool_size = Column(Integer, nullable=False, default=20)
    warm_pool_min = Column(Integer, nullable=False, default=5)
    max_burst_size = Column(Integer, nullable=False, default=5)
    default_region = Column(String(10), nullable=False, default="iad")
    machine_size = Column(String(50), nullable=False, default="shared-cpu-2x")
    machine_memory_mb = Column(Integer, nullable=False, default=2048)
    browser_image = Column(Text, nullable=False, default="")
    paused = Column(Boolean, nullable=False, default=False)
    updated_at = Column(
        DateTime, nullable=False, default=func.now(), onupdate=func.now()
    )


class Machine(Base):
    __tablename__ = "machines"

    id = Column(String(50), primary_key=True)  # Fly machine ID
    pool = Column(
        String(20), nullable=False, default="cold", index=True
    )  # cold, starting, hot, assigned, stopping, destroy_queue, destroying, destroyed
    fly_app = Column(String(100), nullable=False)
    region = Column(String(10), nullable=False)
    size = Column(String(50), nullable=False)
    image = Column(Text, nullable=False)
    ip = Column(String(100), nullable=True)  # 6PN private IP
    created_at = Column(DateTime, nullable=False, default=func.now())
    destroyed_at = Column(DateTime, nullable=True)
    session_id = Column(String(50), nullable=True)  # Plain column, no FK (avoids circular ref)
    cost_cents = Column(Integer, nullable=True)
    # Hot-time tracking for unit economics
    hot_since = Column(DateTime, nullable=True)  # When machine last became hot/assigned (running)
    total_hot_seconds = Column(Integer, nullable=False, default=0)  # Accumulated running time
    # When pool last changed. Null for rows written before it existed.
    state_changed_at = Column(DateTime, nullable=True)
    # Incremented on every state transition. The server default keeps inserts
    # from code that does not know the column valid.
    generation = Column(Integer, nullable=False, default=0, server_default=text("0"))

    state_transitions = relationship(
        "MachineStateTransition", back_populates="machine", lazy="dynamic"
    )


class Session(Base):
    __tablename__ = "sessions"

    id = Column(String(50), primary_key=True)
    machine_id = Column(String(50), nullable=True)  # Plain column, no FK
    status = Column(
        String(20), nullable=False, default="pending", index=True
    )  # pending, live, released, expired, lost
    api_key = Column(String(100), nullable=True)
    steel_session_id = Column(String(100), nullable=True)
    websocket_url = Column(Text, nullable=True)
    viewer_url = Column(Text, nullable=True)
    proxy_url = Column(Text, nullable=True)
    ttl = Column(Integer, nullable=False, default=600)
    created_at = Column(DateTime, nullable=False, default=func.now())
    started_at = Column(DateTime, nullable=True)
    expires_at = Column(DateTime, nullable=True)
    released_at = Column(DateTime, nullable=True)
    release_reason = Column(String(50), nullable=True)

    extensions = relationship("SessionExtension", back_populates="session")


class SessionExtension(Base):
    __tablename__ = "session_extensions"

    id = Column(Integer, primary_key=True, autoincrement=True)
    session_id = Column(String(50), ForeignKey("sessions.id"), nullable=False)
    extended_by = Column(Integer, nullable=False)
    old_expires_at = Column(DateTime, nullable=False)
    new_expires_at = Column(DateTime, nullable=False)
    created_at = Column(DateTime, nullable=False, default=func.now())

    session = relationship("Session", back_populates="extensions")


class MachineStateTransition(Base):
    __tablename__ = "machine_state_transitions"

    id = Column(Integer, primary_key=True, autoincrement=True)
    machine_id = Column(String(50), ForeignKey("machines.id"), nullable=False)
    from_state = Column(String(20), nullable=False)
    to_state = Column(String(20), nullable=False)
    reason = Column(Text, nullable=True)
    created_at = Column(DateTime, nullable=False, default=func.now())

    machine = relationship("Machine", back_populates="state_transitions")


class PoolEvent(Base):
    __tablename__ = "pool_events"

    id = Column(Integer, primary_key=True, autoincrement=True)
    event_type = Column(String(50), nullable=False, index=True)
    machine_id = Column(String(50), nullable=True)
    session_id = Column(String(50), nullable=True)
    details = Column(Text, nullable=True)
    created_at = Column(DateTime, nullable=False, default=func.now())


class BootTimeMetric(Base):
    __tablename__ = "boot_time_metrics"

    id = Column(Integer, primary_key=True, autoincrement=True)
    machine_id = Column(String(50), nullable=False)
    region = Column(String(10), nullable=False)
    start_requested_at = Column(DateTime, nullable=False)
    started_at = Column(DateTime, nullable=True)
    health_ok_at = Column(DateTime, nullable=True)
    total_ms = Column(Integer, nullable=True)
    created_at = Column(DateTime, nullable=False, default=func.now())


class WorkerLease(Base):
    """A named lease that one control-plane process holds at a time."""

    __tablename__ = "worker_leases"

    name = Column(String(50), primary_key=True)
    holder = Column(String(100), nullable=False)
    expires_at = Column(DateTime, nullable=False)
