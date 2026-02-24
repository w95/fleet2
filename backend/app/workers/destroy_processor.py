"""Destroy processor — processes destroy queue on a 1s interval."""

import asyncio
import logging
from datetime import datetime
from math import ceil

from app.config import settings
from app.db.engine import async_session_factory
from app.db.operations import (
    pop_destroy_queue,
    record_pool_event,
    record_state_transition,
    update_machine_pool,
)
from app.services.machine_service import MachineService

logger = logging.getLogger(__name__)


async def destroy_processor_loop(machine_svc: MachineService) -> None:
    """Background loop that processes the destroy queue."""
    while True:
        try:
            async with async_session_factory() as db:
                machine = await pop_destroy_queue(db)
                if machine:
                    try:
                        await machine_svc.destroy_machine(machine.id)
                        logger.info(f"Destroyed machine {machine.id}")
                    except Exception as e:
                        logger.error(
                            f"Failed to destroy machine {machine.id} via API: {e}"
                        )
                        # Return to destroy_queue so we retry next cycle
                        machine.pool = "destroy_queue"
                        await db.commit()
                        await asyncio.sleep(1)
                        continue

                    # Fly API confirmed deletion — now finalize in DB
                    now = datetime.utcnow()
                    machine.destroyed_at = now

                    # Accumulate any remaining hot-time before marking destroyed
                    if machine.hot_since:
                        elapsed = int((now - machine.hot_since).total_seconds())
                        machine.total_hot_seconds = (machine.total_hot_seconds or 0) + elapsed
                        machine.hot_since = None

                    machine.pool = "destroyed"

                    # Calculate cost based on actual running time (hot seconds)
                    hot_secs = machine.total_hot_seconds or 0
                    if hot_secs > 0:
                        cost = ceil(hot_secs * (settings.hourly_rate / 3600) * 100)
                        machine.cost_cents = cost
                    else:
                        machine.cost_cents = 0

                    await record_state_transition(
                        db,
                        machine.id,
                        "destroying",
                        "destroyed",
                        "destroy_processor",
                    )
                    await record_pool_event(
                        db,
                        event_type="machine_destroyed",
                        machine_id=machine.id,
                        details=f"cost_cents={machine.cost_cents}",
                    )
                    await db.commit()
        except Exception as e:
            logger.error(f"Destroy processor error: {e}")

        await asyncio.sleep(1)
