"""Destroy processor: deletes one queued machine per second.

Each machine goes through three phases, each in its own short transaction
or none:

1. Pop the machine that has waited longest in ``destroy_queue`` to
   ``destroying`` and commit, keeping the generation the pop produced.
2. Re-check that the row is still ``destroying`` with that generation, then
   ask Fly to delete it, with no transaction open and within
   ``phases.FLY_PHASE_SECONDS`` (see ``app.workers.phases`` for what this
   does and does not guarantee). A 404 counts as deleted.
3. Finalise it as ``destroyed`` with its cost, guarded on ``destroying``
   and that generation. If the machine is still linked to a session, that
   session is locked first and, if still live and bound to this machine,
   ended as ``lost``; the link is cleared in the same write as the
   finalisation.

If the delete fails or runs out of time, the row stays ``destroying``. Past
its deadline the dead watcher requeues it with a fresh timestamp, which puts
it at the back of the queue, so one machine that cannot be deleted never
holds up the rest. Every lock wait is bounded; a step that runs out is
skipped for this pass.

Leadership (``app.workers.leader``): the loop runs a step only while this
process leads, with a check bound to the epoch the step began in; the step asks ``is_leader`` again before the pop and
immediately before the delete. A delete not sent for that reason leaves the
row ``destroying`` for the leader's dead watcher.
"""

import asyncio
import logging

from sqlalchemy import select

from app.db import states
from app.db.engine import async_session_factory
from app.db.models import Machine
from app.db.operations import (
    finalize_destroyed,
    is_lock_timeout,
    lock_session,
    pop_destroy_queue,
    record_pool_event,
    set_lock_timeout,
    update_session_status,
)
from app.services.machine_service import MachineService
from app.workers.cycles import DESTROY_PROCESSOR, worker_cycles
from app.workers.phases import (
    LeaderCheck,
    Leadership,
    NotLeader,
    SessionFactory,
    fly_phase,
    require_leader,
)

logger = logging.getLogger(__name__)

INTERVAL_SECONDS = 1


async def _finalise(
    session_factory: SessionFactory, machine_id: str, generation: int
) -> bool:
    """Phase 3. Returns whether the machine was finalised."""
    async with session_factory() as db:
        await set_lock_timeout(db)
        # The link changes only with a transition, so if it changed since
        # this read the guarded finalisation below refuses.
        session_id = await db.scalar(
            select(Machine.session_id).where(Machine.id == machine_id)
        )
        session = None
        if session_id:
            # Lock order: the session row, then the machine row.
            session = await lock_session(db, session_id)
            if session is not None and not (
                session.status == "live" and session.machine_id == machine_id
            ):
                session = None
        result = await finalize_destroyed(
            db,
            machine_id,
            {states.DESTROYING},
            expected_generation=generation,
            reason="destroy_processor",
            session_id=None,
        )
        if not result.applied:
            await db.rollback()
            logger.warning(
                f"Machine {machine_id} destroyed on Fly but moved on meanwhile "
                f"(now {result.from_state}); not finalised"
            )
            return False
        if session is not None:
            await update_session_status(db, session.id, "lost", "machine_destroyed")
            await record_pool_event(
                db,
                event_type="session_lost",
                machine_id=machine_id,
                session_id=session.id,
                details="machine_destroyed",
            )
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
    return True


async def process_one(
    machine_svc: MachineService,
    session_factory: SessionFactory | None = None,
    *,
    is_leader: LeaderCheck | None = None,
) -> str | None:
    """Destroy the machine at the head of the queue. Returns its ID, or None
    when the queue is empty.

    With ``is_leader`` given (the loop passes it), ``NotLeader`` is raised
    before the pop, with nothing claimed, when it answers False. If it
    answers False after the pop, immediately before the delete, nothing is
    sent and the machine's ID is returned, the row left ``destroying``."""
    session_factory = session_factory or async_session_factory
    require_leader(is_leader)

    # Phase 1: claim. The pop skips locked rows, so it never waits.
    async with session_factory() as db:
        await set_lock_timeout(db)
        claim = await pop_destroy_queue(db, reason="destroy_processor")
        if claim is None:
            await db.rollback()
            return None
        machine_id, generation = claim.machine.id, claim.generation
        await db.commit()

    # Phase 2: the Fly call, no transaction open, only while the claim holds.
    try:
        sent = await fly_phase(
            session_factory,
            machine_id,
            states.DESTROYING,
            generation,
            lambda: machine_svc.destroy_machine(machine_id),
            is_leader=is_leader,
        )
    except NotLeader:
        logger.warning(
            f"Machine {machine_id}: not the worker leader, so the delete was "
            f"not sent; it stays destroying until the leader's dead watcher "
            f"requeues it"
        )
        return machine_id
    except Exception as e:
        logger.error(
            f"Failed to destroy machine {machine_id} via API: {e!r}; "
            f"it stays destroying until the dead watcher requeues it"
        )
        return machine_id
    if not sent:
        logger.warning(
            f"Machine {machine_id} was taken over before the delete was sent; "
            f"not deleting it"
        )
        return machine_id

    # Phase 3: the outcome, guarded on the claim.
    try:
        finalised = await _finalise(session_factory, machine_id, generation)
    except Exception as e:
        if not is_lock_timeout(e):
            raise
        logger.warning(
            f"Machine {machine_id} deleted on Fly but a lock wait ran out; "
            f"it stays destroying until the dead watcher finalises it"
        )
        return machine_id
    if finalised:
        logger.info(f"Destroyed machine {machine_id}")
    return machine_id


async def destroy_processor_loop(
    machine_svc: MachineService,
    session_factory: SessionFactory | None = None,
    *,
    leadership: Leadership,
) -> None:
    """Background loop: one machine every ``INTERVAL_SECONDS``, only when
    ``leadership.begin_cycle()`` (``LeaderLease``) gives a check at the top
    of the step; the step asks that check again before the pop and the
    delete. A step that returns is recorded in ``worker_cycles``
    (``/ready``).

    ``session_factory`` defaults to the application's
    ``async_session_factory``, looked up at each step.
    """
    while True:
        is_leader = leadership.begin_cycle()
        if is_leader is not None:
            try:
                await process_one(machine_svc, session_factory, is_leader=is_leader)
                worker_cycles.completed(DESTROY_PROCESSOR)
            except NotLeader:
                logger.info("Destroy processor step skipped: not the worker leader")
            except Exception as e:
                logger.error(f"Destroy processor error: {e}")

        await asyncio.sleep(INTERVAL_SECONDS)
