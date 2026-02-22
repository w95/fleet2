"""Steel Browser session management service."""

import logging

import httpx

from app.config import settings

logger = logging.getLogger(__name__)


class SessionService:
    """Manages Steel Browser sessions on individual machines."""

    def __init__(self, http_client: httpx.AsyncClient | None = None):
        self._client = http_client

    @property
    def client(self) -> httpx.AsyncClient:
        if self._client is None:
            raise RuntimeError("HTTP client not initialized")
        return self._client

    async def create_steel_session(
        self, machine_ip: str, session_id: str
    ) -> dict:
        """Create a Steel Browser session on a machine.

        POST http://{machine_ip}:{steel_port}/v1/sessions
        """
        url = f"http://{machine_ip}:{settings.steel_port}/v1/sessions"
        payload = {"sessionId": session_id}

        resp = await self.client.post(url, json=payload, timeout=15.0)
        resp.raise_for_status()
        return resp.json()

    async def delete_steel_session(
        self, machine_ip: str, steel_session_id: str
    ) -> None:
        """Delete a Steel Browser session.

        DELETE http://{machine_ip}:{steel_port}/v1/sessions/{id}
        """
        url = f"http://{machine_ip}:{settings.steel_port}/v1/sessions/{steel_session_id}"

        try:
            resp = await self.client.delete(url, timeout=10.0)
            resp.raise_for_status()
        except Exception as e:
            logger.warning(f"Failed to delete steel session {steel_session_id}: {e}")

    async def get_steel_session(
        self, machine_ip: str, steel_session_id: str
    ) -> dict | None:
        """Get Steel Browser session details."""
        url = f"http://{machine_ip}:{settings.steel_port}/v1/sessions/{steel_session_id}"

        try:
            resp = await self.client.get(url, timeout=10.0)
            resp.raise_for_status()
            return resp.json()
        except Exception:
            return None
