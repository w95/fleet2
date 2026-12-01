"""Destroy processor — processes destroy queue on a 1s interval."""

import asyncio
import logging

from app.db import states
from app.db.engine import async_session_factory
from app.db.operations import (
    finalize_destroyed,
    pop_destroy_queue,
    record_pool_event,
    transition_machine,
)
from app.services.machine_service import MachineService

logger = logging.getLogger(__name__)


async def destroy_processor_loop(machine_svc: MachineService) -> None:
    """Background loop that processes the destroy queue."""
    while True:
        try:
            async with async_session_factory() as db:
                claim = await pop_destroy_queue(db, reason="destroy_processor")
                if claim:
                    machine, generation = claim
                    try:
                        await machine_svc.destroy_machine(machine.id)
                        logger.info(f"Destroyed machine {machine.id}")
                    except Exception as e:
                        logger.error(
                            f"Failed to destroy machine {machine.id} via API: {e}"
                        )
                        # Return to destroy_queue so we retry next cycle. The
                        # fresh state_changed_at puts it behind the others.
                        await transition_machine(
                            db,
                            machine.id,
                            states.DESTROY_QUEUE,
                            {states.DESTROYING},
                            expected_generation=generation,
                            reason=f"destroy_failed: {e}",
                        )
                        await db.commit()
                        await asyncio.sleep(1)
                        continue

                    # Fly API confirmed deletion — now finalize in DB: close
                    # the running time and compute the cost from it.
                    result = await finalize_destroyed(
                        db,
                        machine.id,
                        {states.DESTROYING},
                        expected_generation=generation,
                        reason="destroy_processor",
                    )
                    if result.applied:
                        await record_pool_event(
                            db,
                            event_type="machine_destroyed",
                            machine_id=machine.id,
                            details=f"cost_cents={machine.cost_cents}",
                        )
                    else:
                        logger.warning(
                            f"Machine {machine.id} destroyed on Fly but moved "
                            f"to {result.from_state} meanwhile; not finalised"
                        )
                    await db.commit()
        except Exception as e:
            logger.error(f"Destroy processor error: {e}")

        await asyncio.sleep(1)
