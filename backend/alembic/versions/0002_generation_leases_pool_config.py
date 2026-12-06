"""Machine generation and state_changed_at, worker_leases, pool_config row.

Additive only: the previous release keeps serving while this runs. The
machines table is altered last, so its exclusive lock is held as briefly as
possible (see upgrade()).

* machines.state_changed_at: nullable, no backfill.
* machines.generation: non-null with a server default of 0, so rows the
  previous release inserts (it does not know the column) stay valid.
* worker_leases: new table.
* pool_config: the single row (id 1) is inserted if it is missing, and an
  existing row is never touched. Its pool-sizing values come from the
  environment at migration time (DESIRED_POOL_SIZE, WARM_POOL_MIN,
  MAX_BURST_SIZE, DEFAULT_REGION, MACHINE_SIZE, MACHINE_MEMORY_MB): while the
  row is absent the replenisher falls back to exactly those settings, so
  seeding it with them changes nothing. browser_image stays empty so the
  replenisher keeps falling back to BROWSER_IMAGE.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-01
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

from app.config import Settings

# revision identifiers, used by Alembic.
revision: str = "0002"
down_revision: Union[str, None] = "0001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Order matters: machines is altered last. ALTER TABLE takes an exclusive
    # lock that is held until commit, and every machine query of the running
    # release waits behind it. Anything that can wait on other transactions
    # (the seed below can wait on a concurrent insert of the same row) runs
    # before that lock is taken, so the lock is held only for the two ALTERs
    # and the version update that follows them.

    # Read now, not at import: the values are the release environment's.
    settings = Settings()
    op.execute(
        sa.text(
            "INSERT INTO pool_config ("
            " id, desired_pool_size, warm_pool_min, max_burst_size, default_region,"
            " machine_size, machine_memory_mb, browser_image, paused, updated_at"
            ") VALUES ("
            " 1, :desired_pool_size, :warm_pool_min, :max_burst_size, :default_region,"
            " :machine_size, :machine_memory_mb, '', false, now()"
            ") ON CONFLICT (id) DO NOTHING"
        ).bindparams(
            desired_pool_size=settings.desired_pool_size,
            warm_pool_min=settings.warm_pool_min,
            max_burst_size=settings.max_burst_size,
            default_region=settings.default_region,
            machine_size=settings.machine_size,
            machine_memory_mb=settings.machine_memory_mb,
        )
    )

    op.create_table(
        "worker_leases",
        sa.Column("name", sa.String(50), primary_key=True),
        sa.Column("holder", sa.String(100), nullable=False),
        sa.Column("expires_at", sa.DateTime(), nullable=False),
    )

    op.add_column("machines", sa.Column("state_changed_at", sa.DateTime(), nullable=True))
    # Constant default: Postgres 11+ adds it without rewriting the table.
    op.add_column(
        "machines",
        sa.Column("generation", sa.Integer(), nullable=False, server_default=sa.text("0")),
    )


def downgrade() -> None:
    # The pool_config row stays: it may predate this revision, and the
    # previous release reads it the same way.
    op.drop_table("worker_leases")
    op.drop_column("machines", "generation")
    op.drop_column("machines", "state_changed_at")
