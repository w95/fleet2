"""Dead watcher — detects dead/unhealthy machines on a 15s interval.

This is the single source of truth reconciliation loop. It compares
the DB state against the Fly Machines API and fixes any drift.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone

ORPHAN_GRACE_SECONDS = 60  # ignore Fly machines younger than this before destroying

from app.db import states
from app.db.engine import async_session_factory
from app.db.operations import (
    TransitionResult,
    finalize_destroyed,
    list_machines,
    lock_session,
    record_pool_event,
    transition_machine,
    update_session_status,
)
from app.services.machine_service import MachineService

logger = logging.getLogger(__name__)


async def _move_and_end_session(
    db,
    machine,
    move: Callable[[], Awaitable[TransitionResult]],
    reason: str,
) -> bool:
    """Move a machine that may be serving a session, ending that session as
    lost and clearing the link. Returns whether the machine moved.

    Lock order is the session row, then the machine row (inside ``move``).
    The session is changed only if it is still live and bound to this
    machine, and only if the machine's transition applied.
    """
    session = None
    if machine.session_id:
        session = await lock_session(db, machine.session_id)
        if session is not None and not (
            session.status == "live" and session.machine_id == machine.id
        ):
            session = None  # no longer this machine's live session

    if not await move():
        return False

    if session is not None:
        await update_session_status(db, session.id, "lost", reason)
        await record_pool_event(
            db,
            event_type="session_lost",
            machine_id=machine.id,
            session_id=session.id,
            details=reason,
        )
    if machine.session_id:
        machine.session_id = None
    return True


async def dead_watcher_loop(machine_svc: MachineService) -> None:
    """Background loop that detects dead/unhealthy machines."""
    while True:
        try:
            async with async_session_factory() as db:
                # Get all non-destroyed machines from DB (including destroying
                # so we can re-queue stuck destroys)
                db_machines = await list_machines(db, include_destroying=True)

                # Get actual machine states from Fly API
                try:
                    fly_machines = await machine_svc.list_machines()
                except Exception as e:
                    logger.error(f"Failed to list machines from Fly API: {e}")
                    await asyncio.sleep(15)
                    continue

                fly_states = {m["id"]: m for m in fly_machines}

                # --- Phase 1: Destroy Fly orphans (exist on Fly, not in DB) ---
                db_ids = {m.id for m in db_machines}
                for fly_machine in fly_machines:
                    mid = fly_machine["id"]
                    name = fly_machine.get("name", "")
                    if mid not in db_ids and name.startswith("browser-"):
                        # Grace period: skip machines that may still be mid-registration
                        created_at_str = fly_machine.get("created_at", "")
                        if created_at_str:
                            try:
                                created_at = datetime.fromisoformat(
                                    created_at_str.replace("Z", "+00:00")
                                )
                                age = (datetime.now(timezone.utc) - created_at).total_seconds()
                                if age < ORPHAN_GRACE_SECONDS:
                                    continue
                            except (ValueError, TypeError):
                                pass
                        logger.warning(
                            f"Orphan machine {mid} ({name}) found on Fly, destroying"
                        )
                        try:
                            await machine_svc.destroy_machine(mid)
                        except Exception as e:
                            logger.error(f"Failed to destroy orphan {mid}: {e}")

                # --- Phase 2: Reconcile each DB machine ---
                for db_machine in db_machines:
                    fly_data = fly_states.get(db_machine.id)

                    # Every write below is guarded on the state and generation
                    # read above, so a machine that moved on since is skipped.
                    snapshot_pool = db_machine.pool
                    snapshot_generation = db_machine.generation

                    async def move(to_state: str, reason: str):
                        return await transition_machine(
                            db,
                            db_machine.id,
                            to_state,
                            {snapshot_pool},
                            expected_generation=snapshot_generation,
                            reason=reason,
                        )

                    async def finalize(reason: str):
                        return await finalize_destroyed(
                            db,
                            db_machine.id,
                            {snapshot_pool},
                            expected_generation=snapshot_generation,
                            reason=reason,
                        )

                    # Machine exists in DB but not on Fly — it's gone
                    if not fly_data:
                        if db_machine.pool not in ("destroyed", "destroying", "destroy_queue"):
                            logger.warning(
                                f"Machine {db_machine.id} missing from Fly API, "
                                f"marking as destroyed"
                            )
                            if not await _move_and_end_session(
                                db,
                                db_machine,
                                lambda: finalize("missing_from_fly_api"),
                                "machine_disappeared",
                            ):
                                continue
                            await record_pool_event(
                                db,
                                event_type="machine_lost",
                                machine_id=db_machine.id,
                                details="Machine not found in Fly API",
                            )
                        continue

                    fly_state = fly_data.get("state", "")

                    # --- "destroying" machines that still exist on Fly ---
                    # The destroy_processor failed; re-queue for retry.
                    if db_machine.pool == "destroying":
                        if fly_state == "destroyed":
                            await finalize("confirmed_destroyed")
                        else:
                            logger.warning(
                                f"Machine {db_machine.id} stuck in destroying "
                                f"(Fly: {fly_state}), re-queuing"
                            )
                            await move(states.DESTROY_QUEUE, "retry_destroy")
                        continue

                    # --- "starting" machines: backend may have reloaded mid-warmup ---
                    if db_machine.pool == "starting":
                        if fly_state == "started":
                            logger.info(
                                f"Machine {db_machine.id} stuck in starting, "
                                f"Fly says started -> promoting to hot"
                            )
                            await move(states.HOT, "dead_watcher_reconcile")
                        elif fly_state in ("stopped", "stopping"):
                            logger.info(
                                f"Machine {db_machine.id} stuck in starting, "
                                f"Fly says {fly_state} -> resetting to cold"
                            )
                            await move(states.COLD, "dead_watcher_reconcile")
                        continue

                    # --- "stopping" machines: reconcile to actual Fly state ---
                    if db_machine.pool == "stopping":
                        if fly_state in ("stopped", "created"):
                            await move(states.COLD, "dead_watcher_reconcile")
                        elif fly_state == "started":
                            # Stop didn't take effect; try again
                            try:
                                await machine_svc.stop_machine(db_machine.id)
                            except Exception:
                                pass
                            await move(states.COLD, "retry_stop")
                        continue

                    # --- "cold" machine that is actually running on Fly ---
                    # This is a billing leak! Stop the machine to save money.
                    if db_machine.pool == "cold" and fly_state == "started":
                        logger.warning(
                            f"Machine {db_machine.id} is cold in DB but "
                            f"started on Fly -> STOPPING to prevent billing leak"
                        )
                        try:
                            await machine_svc.stop_machine(db_machine.id)
                        except Exception as e:
                            logger.error(
                                f"Failed to stop leaked machine {db_machine.id}: {e}"
                            )
                            # If we can't stop it, queue for destruction
                            await move(
                                states.DESTROY_QUEUE, "cannot_stop_leaked_machine"
                            )
                        await record_pool_event(
                            db,
                            event_type="billing_leak_stopped",
                            machine_id=db_machine.id,
                            details="cold in DB but started on Fly, stopped",
                        )
                        continue

                    # --- "hot" machine that is actually stopped on Fly ---
                    if db_machine.pool == "hot" and fly_state in (
                        "stopped",
                        "stopping",
                    ):
                        logger.info(
                            f"Machine {db_machine.id} is hot in DB but "
                            f"{fly_state} on Fly -> resetting to cold"
                        )
                        if not await move(states.COLD, "dead_watcher_reconcile"):
                            continue
                        await record_pool_event(
                            db,
                            event_type="machine_state_reconciled",
                            machine_id=db_machine.id,
                            details=f"hot->cold (Fly says {fly_state})",
                        )
                        continue

                    # --- "assigned" machine unexpectedly stopped/destroyed ---
                    if db_machine.pool == "assigned" and fly_state in (
                        "stopped",
                        "stopping",
                        "destroyed",
                    ):
                        logger.warning(
                            f"Machine {db_machine.id} unexpectedly {fly_state}, "
                            f"session {db_machine.session_id} lost"
                        )
                        if fly_state == "destroyed":
                            do_move = lambda: finalize(f"unexpected_{fly_state}")
                        else:
                            do_move = lambda: move(
                                states.COLD, f"unexpected_{fly_state}"
                            )
                        if not await _move_and_end_session(
                            db, db_machine, do_move, f"machine_{fly_state}"
                        ):
                            continue
                        await record_pool_event(
                            db,
                            event_type="machine_unexpected_state",
                            machine_id=db_machine.id,
                            details=f"expected=assigned, actual={fly_state}",
                        )
                        continue

                    # --- Health check failures (hot or assigned machines) ---
                    checks = fly_data.get("checks", [])
                    if checks and db_machine.pool in ("hot", "assigned"):
                        failing = [
                            c
                            for c in checks
                            if c.get("status") == "critical"
                        ]
                        if failing:
                            logger.warning(
                                f"Machine {db_machine.id} failing health checks"
                            )
                            if not await _move_and_end_session(
                                db,
                                db_machine,
                                lambda: move(
                                    states.DESTROY_QUEUE, "health_check_failed"
                                ),
                                "health_check_failed",
                            ):
                                continue
                            await record_pool_event(
                                db,
                                event_type="machine_unhealthy",
                                machine_id=db_machine.id,
                                details="Health checks critical",
                            )

                await db.commit()
        except Exception as e:
            logger.error(f"Dead watcher error: {e}")

        await asyncio.sleep(15)
