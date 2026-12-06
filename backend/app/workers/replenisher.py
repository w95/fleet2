"""Replenisher — maintains pool size on a 10s interval."""

import asyncio
import logging
import uuid

from app.config import settings
from app.db import states
from app.db.engine import async_session_factory
from app.db.operations import (
    claim_cold_machine,
    count_machines_by_pool,
    get_pool_config,
    insert_machine_if_absent,
    record_pool_event,
    record_state_transition,
    transition_machine,
)
from app.services.machine_service import MachineService

logger = logging.getLogger(__name__)


async def replenisher_loop(machine_svc: MachineService) -> None:
    """Background loop that maintains pool size."""
    while True:
        try:
            async with async_session_factory() as db:
                # Check if pool is paused
                config = await get_pool_config(db)
                if config and config.paused:
                    await asyncio.sleep(10)
                    continue

                desired_size = (
                    config.desired_pool_size if config else settings.desired_pool_size
                )
                warm_min = config.warm_pool_min if config else settings.warm_pool_min
                max_burst = config.max_burst_size if config else settings.max_burst_size
                image = config.browser_image if config and config.browser_image else settings.browser_image
                region = config.default_region if config else settings.default_region

                counts = await count_machines_by_pool(db)
                # The counts include machines being destroyed; they have never
                # counted towards the pool size here.
                total = sum(
                    n for pool, n in counts.items() if pool != states.DESTROYING
                )
                hot_count = counts.get("hot", 0)
                cold_count = counts.get("cold", 0)

                # Create new machines if below desired pool size
                machines_needed = desired_size - total
                if machines_needed > 0:
                    to_create = min(machines_needed, max_burst)
                    for _ in range(to_create):
                        # Re-check pause flag before each machine creation
                        # to handle pool/stop racing with replenisher
                        config = await get_pool_config(db)
                        if config and config.paused:
                            break
                        try:
                            short_id = uuid.uuid4().hex[:8]
                            result = await machine_svc.create_machine(
                                region=region,
                                image=image,
                                name=f"browser-{short_id}",
                            )
                            fly_id = result["id"]
                            ip = (
                                result.get("private_ip")
                                or result.get("privateIp")
                                or ""
                            )

                            # The dead watcher may already have adopted this
                            # machine as an orphan (a row in destroy_queue).
                            # Then it is not ours: leave it to the destroy
                            # processor, provision nothing, and carry on. A
                            # conflict does not abort this transaction.
                            if not await insert_machine_if_absent(
                                db,
                                machine_id=fly_id,
                                fly_app=settings.fly_browser_app,
                                region=region,
                                size=settings.machine_size,
                                image=image,
                                ip=ip,
                                pool="cold",
                            ):
                                logger.warning(
                                    f"Machine {fly_id} already has a row (adopted "
                                    f"as an orphan); not registering it"
                                )
                                await asyncio.sleep(1)  # rate limit, as below
                                continue
                            await record_state_transition(
                                db, fly_id, "created", "cold", "replenisher"
                            )

                            # Stop the machine immediately (pool as cold)
                            try:
                                await machine_svc.stop_machine(fly_id)
                            except Exception:
                                pass  # Machine may already be stopped

                            # Set DOMAIN so Steel generates correct URLs
                            # (must be done after stopping — Fly requires stopped state for updates)
                            if settings.use_browser_proxy:
                                try:
                                    config = result.get("config", {})
                                    env = config.get("env", {})
                                    env["DOMAIN"] = f"{fly_id}.{settings.browser_proxy_domain}"
                                    config["env"] = env
                                    await machine_svc.update_machine(fly_id, config)
                                except Exception as e:
                                    logger.warning(f"Failed to set DOMAIN on {fly_id}: {e}")

                            await record_pool_event(
                                db,
                                event_type="machine_created",
                                machine_id=fly_id,
                                details=f"region={region}",
                            )
                            logger.info(f"Created machine {fly_id} in {region}")

                            # Rate limit: 1 create/s
                            await asyncio.sleep(1)
                        except Exception as e:
                            logger.error(f"Failed to create machine: {e}")
                            break

                # Start cold machines to maintain warm pool
                warm_needed = warm_min - hot_count
                if warm_needed > 0 and cold_count > 0:
                    to_start = min(warm_needed, cold_count, max_burst)
                    for _ in range(to_start):
                        # Re-check pause flag before each start
                        config = await get_pool_config(db)
                        if config and config.paused:
                            break
                        try:
                            claim = await claim_cold_machine(
                                db, reason="replenisher_warm"
                            )
                            if not claim:
                                break
                            machine, generation = claim

                            await machine_svc.start_machine(machine.id)
                            started = await machine_svc.wait_for_state(
                                machine.id, "started", timeout=30
                            )

                            if started:
                                await transition_machine(
                                    db,
                                    machine.id,
                                    states.HOT,
                                    {states.STARTING},
                                    expected_generation=generation,
                                    reason="replenisher_warm",
                                )
                                logger.info(f"Started cold machine {machine.id} -> hot")
                            else:
                                await transition_machine(
                                    db,
                                    machine.id,
                                    states.COLD,
                                    {states.STARTING},
                                    expected_generation=generation,
                                    reason="start_timeout",
                                )
                                logger.warning(
                                    f"Machine {machine.id} failed to start"
                                )

                            # Rate limit
                            await asyncio.sleep(1)
                        except Exception as e:
                            logger.error(f"Failed to start cold machine: {e}")
                            break

                await db.commit()
        except Exception as e:
            logger.error(f"Replenisher error: {e}")

        await asyncio.sleep(10)
