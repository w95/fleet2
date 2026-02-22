"""Dead watcher — detects dead/unhealthy machines on a 15s interval."""

import asyncio
import logging

from app.db.engine import async_session_factory
from app.db.operations import (
    get_machine,
    list_machines,
    record_pool_event,
    update_machine_pool,
    update_session_status,
)
from app.services.machine_service import MachineService

logger = logging.getLogger(__name__)


async def dead_watcher_loop(machine_svc: MachineService) -> None:
    """Background loop that detects dead/unhealthy machines."""
    while True:
        try:
            async with async_session_factory() as db:
                # Get all non-destroyed machines from DB
                db_machines = await list_machines(db)
                if not db_machines:
                    await asyncio.sleep(15)
                    continue

                # Get actual machine states from Fly API
                try:
                    fly_machines = await machine_svc.list_machines()
                except Exception as e:
                    logger.error(f"Failed to list machines from Fly API: {e}")
                    await asyncio.sleep(15)
                    continue

                fly_states = {m["id"]: m for m in fly_machines}

                for db_machine in db_machines:
                    fly_data = fly_states.get(db_machine.id)

                    if not fly_data:
                        # Machine exists in DB but not in Fly — it's gone
                        if db_machine.pool not in ("destroyed", "destroy_queue"):
                            logger.warning(
                                f"Machine {db_machine.id} missing from Fly API, "
                                f"marking as destroyed"
                            )
                            if db_machine.session_id:
                                await update_session_status(
                                    db,
                                    db_machine.session_id,
                                    "lost",
                                    "machine_disappeared",
                                )
                            await update_machine_pool(
                                db,
                                db_machine.id,
                                "destroyed",
                                "missing_from_fly_api",
                            )
                            await record_pool_event(
                                db,
                                event_type="machine_lost",
                                machine_id=db_machine.id,
                                session_id=db_machine.session_id,
                                details="Machine not found in Fly API",
                            )
                        continue

                    fly_state = fly_data.get("state", "")

                    # Check for unexpected stops (assigned machine stopped)
                    if db_machine.pool == "assigned" and fly_state in (
                        "stopped",
                        "stopping",
                        "destroyed",
                    ):
                        logger.warning(
                            f"Machine {db_machine.id} unexpectedly {fly_state}, "
                            f"session {db_machine.session_id} lost"
                        )
                        if db_machine.session_id:
                            await update_session_status(
                                db,
                                db_machine.session_id,
                                "lost",
                                f"machine_{fly_state}",
                            )
                        new_pool = (
                            "destroyed"
                            if fly_state == "destroyed"
                            else "cold"
                        )
                        await update_machine_pool(
                            db,
                            db_machine.id,
                            new_pool,
                            f"unexpected_{fly_state}",
                        )
                        await record_pool_event(
                            db,
                            event_type="machine_unexpected_state",
                            machine_id=db_machine.id,
                            session_id=db_machine.session_id,
                            details=f"expected=assigned, actual={fly_state}",
                        )

                    # Check for health check failures
                    checks = fly_data.get("checks", [])
                    if checks:
                        failing = [
                            c
                            for c in checks
                            if c.get("status") == "critical"
                        ]
                        if (
                            failing
                            and db_machine.pool in ("hot", "assigned")
                        ):
                            logger.warning(
                                f"Machine {db_machine.id} failing health checks"
                            )
                            if db_machine.session_id:
                                await update_session_status(
                                    db,
                                    db_machine.session_id,
                                    "lost",
                                    "health_check_failed",
                                )
                            await update_machine_pool(
                                db,
                                db_machine.id,
                                "destroy_queue",
                                "health_check_failed",
                            )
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
