"""TTL enforcer — releases expired sessions on a 5s interval."""

import asyncio
import logging

from app.db.engine import async_session_factory
from app.db.operations import get_expired_sessions
from app.services.machine_service import MachineService
from app.services.pool_manager import PoolManager
from app.services.proxy_service import ProxyService
from app.services.session_service import SessionService

logger = logging.getLogger(__name__)


async def ttl_enforcer_loop(
    machine_svc: MachineService,
    session_svc: SessionService,
    proxy_svc: ProxyService,
) -> None:
    """Background loop that enforces session TTLs."""
    pool_mgr = PoolManager(machine_svc, session_svc, proxy_svc)

    while True:
        try:
            async with async_session_factory() as db:
                expired = await get_expired_sessions(db)
                for session in expired:
                    try:
                        logger.info(f"TTL expired for session {session.id}")
                        await pool_mgr.release_session(
                            db, session.id, reason="ttl_expired"
                        )
                    except Exception as e:
                        logger.error(
                            f"Failed to release expired session {session.id}: {e}"
                        )
                await db.commit()
        except Exception as e:
            logger.error(f"TTL enforcer error: {e}")

        await asyncio.sleep(5)
