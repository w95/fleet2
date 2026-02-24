"""Proxy service — manages traffic routing via Fly cordon/uncordon."""

import logging

from app.config import settings
from app.services.machine_service import MachineService

logger = logging.getLogger(__name__)


class ProxyService:
    """Simplified proxy management using Fly Proxy cordon/uncordon."""

    def __init__(self, machine_svc: MachineService):
        self.machine_svc = machine_svc

    async def register_session(
        self, machine_id: str, session_id: str
    ) -> None:
        """Uncordon machine and set session metadata."""
        try:
            await self.machine_svc.uncordon(machine_id)
        except Exception as e:
            logger.warning(f"Failed to uncordon {machine_id}: {e}")

        try:
            await self.machine_svc.set_metadata(machine_id, "session_id", session_id)
            await self.machine_svc.set_metadata(machine_id, "pool", "assigned")
        except Exception as e:
            logger.warning(f"Failed to set metadata on {machine_id}: {e}")

    async def unregister_session(self, machine_id: str) -> None:
        """Cordon machine and clear session metadata."""
        try:
            await self.machine_svc.cordon(machine_id)
        except Exception as e:
            logger.warning(f"Failed to cordon {machine_id}: {e}")

        try:
            await self.machine_svc.set_metadata(machine_id, "pool", "cold")
        except Exception as e:
            logger.warning(f"Failed to clear metadata on {machine_id}: {e}")

    def get_proxy_url(self, session_id: str) -> str:
        """Return the proxy URL for a session."""
        if settings.use_browser_proxy:
            return f"https://{session_id}.{settings.browser_proxy_domain}"
        return f"https://{settings.fly_browser_app}.fly.dev"
