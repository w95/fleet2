"""Destroy processor — processes destroy queue on a 1s interval."""

import asyncio
import logging
from math import ceil

from app.config import settings
from app.db.engine import async_session_factory
from app.db.operations import (
    pop_destroy_queue,
    record_pool_event,
    record_state_transition,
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

                    # Calculate cost
                    if machine.created_at and machine.destroyed_at:
                        seconds = (
                            machine.destroyed_at - machine.created_at
                        ).total_seconds()
                        cost = ceil(seconds * (settings.hourly_rate / 3600) * 100)
                        machine.cost_cents = cost

                    await record_state_transition(
                        db,
                        machine.id,
                        "destroy_queue",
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
