"""Pool manager — handles session claiming and machine lifecycle."""

import logging
import secrets
from datetime import datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import operations as ops
from app.db import states
from app.services.machine_service import MachineService
from app.services.proxy_service import ProxyService
from app.services.session_service import SessionService

logger = logging.getLogger(__name__)

SESSION_ROUTING_NOT_CONFIGURED = (
    "Session routing is not configured: BROWSER_PROXY_DOMAIN must be set "
    "when running on Fly"
)


class PoolManager:
    """Core pool logic: claim machines, create sessions, manage pool size."""

    def __init__(
        self,
        machine_svc: MachineService,
        session_svc: SessionService,
        proxy_svc: ProxyService,
    ):
        self.machine_svc = machine_svc
        self.session_svc = session_svc
        self.proxy_svc = proxy_svc

    async def create_session(
        self,
        db: AsyncSession,
        ttl: int | None = None,
        api_key: str | None = None,
        region: str | None = None,
    ) -> dict:
        """Claim a machine and create a browser session.

        1. Try to claim a hot machine
        2. If none, try to start a cold machine
        3. Create Steel session on the machine
        4. Uncordon for traffic
        5. Return connection URLs
        """
        # Refuse before claiming anything: without a proxy domain there is no
        # per-session URL to hand out (see Settings.session_routing_configured).
        if not settings.session_routing_configured:
            raise RuntimeError(SESSION_ROUTING_NOT_CONFIGURED)

        ttl = ttl or settings.default_session_ttl
        # The session ID is the only credential the proxy checks, so it must
        # be unguessable. Lowercase hex keeps it a valid DNS label.
        session_id = secrets.token_hex(16)

        # Step 1: Try hot machine
        claim = await ops.claim_hot_machine(db, reason="session_claim")
        machine = claim.machine if claim else None

        # Step 2: Fall back to cold machines (try up to 3)
        if not machine:
            last_error = None
            for _attempt in range(3):
                cold_claim = await ops.claim_cold_machine(
                    db, reason="session_cold_start"
                )
                if not cold_claim:
                    break
                cold, generation = cold_claim
                start_time = datetime.utcnow()
                # Only the Fly calls are retried on another machine. A database
                # or metric error after the claim aborts the allocation (and
                # the request's transaction with it) rather than leaving this
                # machine assigned with no session.
                try:
                    await self.machine_svc.start_machine(cold.id)
                    started = await self.machine_svc.wait_for_state(
                        cold.id, "started", timeout=30
                    )
                except Exception as e:
                    last_error = f"Failed to start cold machine {cold.id}: {e}"
                    logger.error(last_error)
                    await ops.transition_machine(
                        db,
                        cold.id,
                        states.COLD,
                        {states.STARTING},
                        expected_generation=generation,
                        reason=f"start_failed: {e}",
                    )
                    continue

                if not started:
                    await ops.transition_machine(
                        db,
                        cold.id,
                        states.COLD,
                        {states.STARTING},
                        expected_generation=generation,
                        reason="start_timeout",
                    )
                    last_error = f"Machine {cold.id} failed to start in time"
                    logger.warning(last_error)
                    continue

                assigned = await ops.transition_machine(
                    db,
                    cold.id,
                    states.ASSIGNED,
                    {states.STARTING},
                    expected_generation=generation,
                    reason="session_claim",
                )
                if not assigned.applied:
                    # Someone else moved it on while it started; it is
                    # not ours to hand out.
                    last_error = (
                        f"Machine {cold.id} changed state while starting "
                        f"(now {assigned.from_state})"
                    )
                    logger.warning(last_error)
                    continue

                # Record boot metric
                end_time = datetime.utcnow()
                total_ms = int((end_time - start_time).total_seconds() * 1000)
                await ops.record_boot_metric(
                    db,
                    cold.id,
                    cold.region,
                    start_requested_at=start_time,
                    started_at=end_time,
                    total_ms=total_ms,
                )
                machine = cold
                break

        if not machine:
            raise RuntimeError(
                f"No machines available (hot=0, cold exhausted: {last_error})"
                if not machine and last_error
                else "No machines available in pool"
            )

        # Step 3: Uncordon machine for traffic
        try:
            await self.proxy_svc.register_session(machine.id, session_id)
        except Exception as e:
            logger.warning(f"Failed to uncordon machine {machine.id}: {e}")

        # Step 4: Build connection URLs
        proxy_url = self.proxy_svc.get_proxy_url(session_id)
        if settings.use_browser_proxy:
            ws_base = f"wss://{session_id}.{settings.browser_proxy_domain}"
        else:
            ws_base = f"wss://{settings.fly_browser_app}.fly.dev"

        # Step 5: Record session
        now = datetime.utcnow()
        session = await ops.create_session_record(
            db,
            session_id=session_id,
            machine_id=machine.id,
            api_key=api_key,
            ttl=ttl,
        )
        session.status = "live"
        session.started_at = now
        session.expires_at = now + timedelta(seconds=ttl)
        session.websocket_url = ws_base
        session.viewer_url = f"{proxy_url}/viewer"
        session.proxy_url = proxy_url

        machine.session_id = session_id
        await db.flush()

        await ops.record_pool_event(
            db,
            event_type="session_created",
            machine_id=machine.id,
            session_id=session_id,
            details=f"ttl={ttl}",
        )

        return {
            "id": session_id,
            "status": "live",
            "machine_id": machine.id,
            "websocket_url": session.websocket_url,
            "viewer_url": session.viewer_url,
            "proxy_url": session.proxy_url,
            "ttl": ttl,
            "created_at": session.created_at.isoformat(),
            "expires_at": session.expires_at.isoformat(),
        }

    async def release_session(
        self, db: AsyncSession, session_id: str, reason: str = "user_release"
    ) -> None:
        """Release a session: stop machine, cordon, update records."""
        session = await ops.get_session(db, session_id)
        if not session or session.status != "live":
            return

        machine_id = session.machine_id

        # Delete Steel session
        if machine_id:
            machine = await ops.get_machine(db, machine_id)
            if machine and machine.ip:
                try:
                    await self.session_svc.delete_steel_session(
                        machine.ip,
                        session.steel_session_id or "",
                        machine_id=machine.id,
                    )
                except Exception as e:
                    logger.warning(f"Failed to delete steel session: {e}")

            # Cordon and stop machine
            try:
                await self.proxy_svc.unregister_session(machine_id)
            except Exception as e:
                logger.warning(f"Failed to cordon machine {machine_id}: {e}")

            stop_error: Exception | None = None
            try:
                await self.machine_svc.stop_machine(machine_id)
            except Exception as e:
                logger.error(f"Failed to stop machine {machine_id}: {e}")
                stop_error = e

            # Lock order: the session row before the machine row.
            await ops.lock_session(db, session_id)
            if stop_error is None:
                await ops.transition_machine(
                    db,
                    machine_id,
                    states.COLD,
                    {states.ASSIGNED},
                    reason=f"session_released: {reason}",
                )
            else:
                await ops.transition_machine(
                    db,
                    machine_id,
                    states.DESTROY_QUEUE,
                    {states.ASSIGNED},
                    reason=f"stop_failed: {stop_error}",
                )

            if machine:
                machine.session_id = None

        await ops.update_session_status(db, session_id, "released", reason)
        await ops.record_pool_event(
            db,
            event_type="session_released",
            machine_id=machine_id,
            session_id=session_id,
            details=reason,
        )

    async def extend_session(
        self, db: AsyncSession, session_id: str, extend_by: int
    ) -> dict:
        """Extend a session's TTL."""
        session = await ops.get_session(db, session_id)
        if not session or session.status != "live":
            raise ValueError("Session not found or not live")

        if not session.expires_at:
            raise ValueError("Session has no expiration")

        old_expires = session.expires_at
        new_expires = old_expires + timedelta(seconds=extend_by)

        # Check max TTL
        if session.started_at:
            total_ttl = (new_expires - session.started_at).total_seconds()
            if total_ttl > settings.max_session_ttl:
                raise ValueError(
                    f"Total TTL would exceed max of {settings.max_session_ttl}s"
                )

        session.expires_at = new_expires
        session.ttl = session.ttl + extend_by

        await ops.create_session_extension(
            db, session_id, extend_by, old_expires, new_expires
        )
        await db.flush()

        return {
            "id": session_id,
            "new_expires_at": new_expires.isoformat(),
            "ttl": session.ttl,
        }
