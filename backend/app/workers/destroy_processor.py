"""Destroy processor: deletes one queued machine per second.

Each machine goes through three phases, each in its own short transaction
or none:

1. Pop the machine that has waited longest in ``destroy_queue`` to
   ``destroying`` and commit, keeping the generation the pop produced.
2. Ask Fly to delete it, with no transaction open. A 404 counts as deleted.
3. Finalise it as ``destroyed`` with its cost, guarded on ``destroying``
   and that generation.

If the delete fails the row stays ``destroying``. Past its deadline the dead
watcher requeues it with a fresh timestamp, which puts it at the back of the
queue, so one machine that cannot be deleted never holds up the rest.
"""

import asyncio
import logging
from collections.abc import Callable

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import states
from app.db.engine import async_session_factory
from app.db.models import Machine
from app.db.operations import finalize_destroyed, pop_destroy_queue, record_pool_event
from app.services.machine_service import MachineService

logger = logging.getLogger(__name__)

INTERVAL_SECONDS = 1

SessionFactory = Callable[[], AsyncSession]


async def process_one(
    machine_svc: MachineService, session_factory: SessionFactory | None = None
) -> str | None:
    """Destroy the machine at the head of the queue. Returns its ID, or None
    when the queue is empty."""
    session_factory = session_factory or async_session_factory

    # Phase 1: claim.
    async with session_factory() as db:
        claim = await pop_destroy_queue(db, reason="destroy_processor")
        if claim is None:
            await db.rollback()
            return None
        machine_id, generation = claim.machine.id, claim.generation
        await db.commit()

    # Phase 2: the Fly call, no transaction open.
    try:
        await machine_svc.destroy_machine(machine_id)
    except Exception as e:
        logger.error(
            f"Failed to destroy machine {machine_id} via API: {e}; "
            f"it stays destroying until the dead watcher requeues it"
        )
        return machine_id

    # Phase 3: the outcome, guarded on the claim.
    async with session_factory() as db:
        result = await finalize_destroyed(
            db,
            machine_id,
            {states.DESTROYING},
            expected_generation=generation,
            reason="destroy_processor",
        )
        if not result.applied:
            await db.rollback()
            logger.warning(
                f"Machine {machine_id} destroyed on Fly but moved on meanwhile "
                f"(now {result.from_state}); not finalised"
            )
            return machine_id
        cost = await db.scalar(
            select(Machine.cost_cents).where(Machine.id == machine_id)
        )
        await record_pool_event(
            db,
            event_type="machine_destroyed",
            machine_id=machine_id,
            details=f"cost_cents={cost}",
        )
        await db.commit()
    logger.info(f"Destroyed machine {machine_id}")
    return machine_id


async def destroy_processor_loop(
    machine_svc: MachineService, session_factory: SessionFactory | None = None
) -> None:
    """Background loop: one machine every ``INTERVAL_SECONDS``.

    ``session_factory`` defaults to the application's
    ``async_session_factory``, looked up at each step.
    """
    while True:
        try:
            await process_one(machine_svc, session_factory)
        except Exception as e:
            logger.error(f"Destroy processor error: {e}")

        await asyncio.sleep(INTERVAL_SECONDS)
