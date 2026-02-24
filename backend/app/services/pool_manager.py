"""Pool manager — handles session claiming and machine lifecycle."""

import logging
import uuid
from datetime import datetime, timedelta
from urllib.parse import urlparse

from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import operations as ops
from app.services.machine_service import MachineService
from app.services.proxy_service import ProxyService
from app.services.session_service import SessionService

logger = logging.getLogger(__name__)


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
        ttl = ttl or settings.default_session_ttl
        session_id = uuid.uuid4().hex[:12]

        # Step 1: Try hot machine
        machine = await ops.claim_hot_machine(db)

        # Step 2: Fall back to cold machine
        if not machine:
            machine = await ops.claim_cold_machine(db)
            if machine:
                start_time = datetime.utcnow()
                try:
                    await self.machine_svc.start_machine(machine.id)
                    started = await self.machine_svc.wait_for_state(
                        machine.id, "started", timeout=30
                    )
                    if not started:
                        await ops.update_machine_pool(
                            db, machine.id, "cold", "start_timeout"
                        )
                        raise RuntimeError("Machine failed to start in time")

                    machine.pool = "assigned"
                    await ops.record_state_transition(
                        db, machine.id, "starting", "assigned", "session_claim"
                    )

                    # Record boot metric
                    end_time = datetime.utcnow()
                    total_ms = int((end_time - start_time).total_seconds() * 1000)
                    await ops.record_boot_metric(
                        db,
                        machine.id,
                        machine.region,
                        start_requested_at=start_time,
                        started_at=end_time,
                        total_ms=total_ms,
                    )
                except Exception as e:
                    logger.error(f"Failed to start cold machine {machine.id}: {e}")
                    await ops.update_machine_pool(
                        db, machine.id, "cold", f"start_failed: {e}"
                    )
                    raise

        if not machine:
            raise RuntimeError("No machines available in pool")

        # Step 3: Create Steel session
        try:
            steel_session = await self.session_svc.create_steel_session(
                machine_ip=machine.ip or "",
                session_id=session_id,
                machine_id=machine.id,
            )
        except Exception as e:
            logger.error(f"Failed to create steel session on {machine.id}: {e}")
            await ops.update_machine_pool(
                db, machine.id, "hot", "steel_session_failed"
            )
            raise

        # Step 4: Uncordon
        try:
            await self.proxy_svc.register_session(machine.id, session_id)
        except Exception as e:
            logger.warning(f"Failed to uncordon machine {machine.id}: {e}")

        # Rewrite all URLs from Steel response to use session-based proxy
        if settings.use_browser_proxy:
            proxy_base = f"https://{session_id}.{settings.browser_proxy_domain}"
            ws_base = f"wss://{session_id}.{settings.browser_proxy_domain}"
            for key, val in steel_session.items():
                if not isinstance(val, str) or not val:
                    continue
                if val.startswith(("ws://", "wss://")):
                    parsed = urlparse(val)
                    steel_session[key] = f"{ws_base}{parsed.path}"
                elif val.startswith(("http://", "https://")):
                    parsed = urlparse(val)
                    steel_session[key] = f"{proxy_base}{parsed.path}"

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
        session.steel_session_id = steel_session.get("id")
        session.websocket_url = steel_session.get("websocketUrl")
        session.viewer_url = steel_session.get("sessionViewerUrl")
        session.proxy_url = self.proxy_svc.get_proxy_url(session_id)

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

            try:
                await self.machine_svc.stop_machine(machine_id)
                await ops.update_machine_pool(
                    db, machine_id, "cold", f"session_released: {reason}"
                )
            except Exception as e:
                logger.error(f"Failed to stop machine {machine_id}: {e}")
                await ops.update_machine_pool(
                    db, machine_id, "destroy_queue", f"stop_failed: {e}"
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
