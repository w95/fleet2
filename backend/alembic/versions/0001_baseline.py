"""Baseline: the schema Base.metadata.create_all produced before migrations.

Frozen copy of the models as they stood when Alembic was introduced. Every
database created before then, the production one included, was built by
create_all from those models. The migration runner (app.db.migrate) compares
such a database against baseline_metadata() below before stamping it with
this revision, so this module is the single definition of "the baseline"
for both creating it and recognising it.

Do not edit: change the schema in a new revision instead.

Revision ID: 0001
Revises:
Create Date: 2026-12-01
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from alembic.operations import ops

# revision identifiers, used by Alembic.
revision: str = "0001"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def baseline_metadata() -> sa.MetaData:
    """The seven baseline tables, exactly as create_all built them."""
    metadata = sa.MetaData()

    sa.Table(
        "pool_config",
        metadata,
        # Not SERIAL: the model gave the column a Python default of 1.
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=False),
        sa.Column("desired_pool_size", sa.Integer(), nullable=False),
        sa.Column("warm_pool_min", sa.Integer(), nullable=False),
        sa.Column("max_burst_size", sa.Integer(), nullable=False),
        sa.Column("default_region", sa.String(10), nullable=False),
        sa.Column("machine_size", sa.String(50), nullable=False),
        sa.Column("machine_memory_mb", sa.Integer(), nullable=False),
        sa.Column("browser_image", sa.Text(), nullable=False),
        sa.Column("paused", sa.Boolean(), nullable=False),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
    )

    sa.Table(
        "machines",
        metadata,
        sa.Column("id", sa.String(50), primary_key=True),
        sa.Column("pool", sa.String(20), nullable=False),
        sa.Column("fly_app", sa.String(100), nullable=False),
        sa.Column("region", sa.String(10), nullable=False),
        sa.Column("size", sa.String(50), nullable=False),
        sa.Column("image", sa.Text(), nullable=False),
        sa.Column("ip", sa.String(100), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("destroyed_at", sa.DateTime(), nullable=True),
        sa.Column("session_id", sa.String(50), nullable=True),
        sa.Column("cost_cents", sa.Integer(), nullable=True),
        sa.Column("hot_since", sa.DateTime(), nullable=True),
        sa.Column("total_hot_seconds", sa.Integer(), nullable=False),
        sa.Index("ix_machines_pool", "pool"),
    )

    sa.Table(
        "sessions",
        metadata,
        sa.Column("id", sa.String(50), primary_key=True),
        sa.Column("machine_id", sa.String(50), nullable=True),
        sa.Column("status", sa.String(20), nullable=False),
        sa.Column("api_key", sa.String(100), nullable=True),
        sa.Column("steel_session_id", sa.String(100), nullable=True),
        sa.Column("websocket_url", sa.Text(), nullable=True),
        sa.Column("viewer_url", sa.Text(), nullable=True),
        sa.Column("proxy_url", sa.Text(), nullable=True),
        sa.Column("ttl", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("started_at", sa.DateTime(), nullable=True),
        sa.Column("expires_at", sa.DateTime(), nullable=True),
        sa.Column("released_at", sa.DateTime(), nullable=True),
        sa.Column("release_reason", sa.String(50), nullable=True),
        sa.Index("ix_sessions_status", "status"),
    )

    sa.Table(
        "session_extensions",
        metadata,
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column(
            "session_id", sa.String(50), sa.ForeignKey("sessions.id"), nullable=False
        ),
        sa.Column("extended_by", sa.Integer(), nullable=False),
        sa.Column("old_expires_at", sa.DateTime(), nullable=False),
        sa.Column("new_expires_at", sa.DateTime(), nullable=False),
        sa.Column("created_at", sa.DateTime(), nullable=False),
    )

    sa.Table(
        "machine_state_transitions",
        metadata,
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column(
            "machine_id", sa.String(50), sa.ForeignKey("machines.id"), nullable=False
        ),
        sa.Column("from_state", sa.String(20), nullable=False),
        sa.Column("to_state", sa.String(20), nullable=False),
        sa.Column("reason", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
    )

    sa.Table(
        "pool_events",
        metadata,
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("event_type", sa.String(50), nullable=False),
        sa.Column("machine_id", sa.String(50), nullable=True),
        sa.Column("session_id", sa.String(50), nullable=True),
        sa.Column("details", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Index("ix_pool_events_event_type", "event_type"),
    )

    sa.Table(
        "boot_time_metrics",
        metadata,
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("machine_id", sa.String(50), nullable=False),
        sa.Column("region", sa.String(10), nullable=False),
        sa.Column("start_requested_at", sa.DateTime(), nullable=False),
        sa.Column("started_at", sa.DateTime(), nullable=True),
        sa.Column("health_ok_at", sa.DateTime(), nullable=True),
        sa.Column("total_ms", sa.Integer(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
    )

    return metadata


def upgrade() -> None:
    for table in baseline_metadata().sorted_tables:
        op.invoke(ops.CreateTableOp.from_table(table))
        for index in sorted(table.indexes, key=lambda i: i.name):
            op.invoke(ops.CreateIndexOp.from_index(index))


def downgrade() -> None:
    # Downgrading past the baseline would drop every table, and in a database
    # adopted from create_all that means all of its data.
    raise RuntimeError(
        "refusing to downgrade below the baseline revision 0001: it would drop every "
        "application table and its data. Drop the tables by hand if that is really meant."
    )
