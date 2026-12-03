"""Proxy service — manages traffic routing via Fly cordon/uncordon."""

import logging
from collections.abc import Awaitable, Callable

from app.config import settings
from app.services.machine_service import MachineService

logger = logging.getLogger(__name__)


class ProxyService:
    """Simplified proxy management using Fly Proxy cordon/uncordon."""

    def __init__(self, machine_svc: MachineService):
        self.machine_svc = machine_svc

    def registration_steps(
        self, machine_id: str, session_id: str
    ) -> list[tuple[str, Callable[[], Awaitable[None]]]]:
        """The Fly mutations that register a session on its machine, in
        order, as ``(name, call)`` pairs: uncordon, then the session
        metadata. Callers re-check their claim before each one
        (``machine_flows.register_traffic``)."""
        svc = self.machine_svc
        return [
            ("uncordon", lambda: svc.uncordon(machine_id)),
            (
                "set session metadata on",
                lambda: svc.set_metadata(machine_id, "session_id", session_id),
            ),
            (
                "set pool metadata on",
                lambda: svc.set_metadata(machine_id, "pool", "assigned"),
            ),
        ]

    async def register_session(
        self, machine_id: str, session_id: str
    ) -> None:
        """Uncordon machine and set session metadata, with no claim
        re-check. Kept for the integration tests; the application never
        calls it: it registers through ``machine_flows.register_traffic``."""
        for name, call in self.registration_steps(machine_id, session_id):
            try:
                await call()
            except Exception as e:
                logger.warning(f"Failed to {name} {machine_id}: {e}")

    async def unregister_session(self, machine_id: str) -> None:
        """Cordon machine and clear session metadata, with no claim
        re-check. Kept for the integration tests; the application never
        calls it: a release cordons through ``machine_flows.stop_claimed``."""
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
