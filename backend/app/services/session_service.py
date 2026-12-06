"""Steel Browser session management service."""

import logging

import httpx

from app.config import settings

logger = logging.getLogger(__name__)

# Must match internalTokenHeader in proxy/main.go.
INTERNAL_TOKEN_HEADER = "X-Fleet-Internal-Token"


def _bracket_ipv6(ip: str) -> str:
    """Wrap IPv6 addresses in brackets for URL construction."""
    if ":" in ip and not ip.startswith("["):
        return f"[{ip}]"
    return ip


class SessionService:
    """Manages Steel Browser sessions on individual machines."""

    def __init__(self, http_client: httpx.AsyncClient | None = None):
        self._client = http_client

    @property
    def client(self) -> httpx.AsyncClient:
        if self._client is None:
            raise RuntimeError("HTTP client not initialized")
        return self._client

    def _base_url(self, machine_ip: str, machine_id: str | None = None) -> str:
        """Build base URL for a browser machine.

        Uses the proxy domain when configured (local dev), otherwise
        connects directly via private IP (production on Fly).
        """
        if settings.use_browser_proxy and machine_id:
            return f"https://{machine_id}.{settings.browser_proxy_domain}"
        return f"http://{_bracket_ipv6(machine_ip)}:{settings.steel_port}"

    def _headers(self, machine_id: str | None = None) -> dict[str, str]:
        """Headers for a browser-machine request.

        The proxy only routes by machine ID for callers holding the internal
        token (it strips the header before forwarding to the machine).
        """
        if (
            settings.use_browser_proxy
            and machine_id
            and settings.internal_api_token
        ):
            return {INTERNAL_TOKEN_HEADER: settings.internal_api_token}
        return {}

    async def create_steel_session(
        self,
        machine_ip: str,
        session_id: str,
        machine_id: str | None = None,
    ) -> dict:
        """Create a Steel Browser session on a machine."""
        url = f"{self._base_url(machine_ip, machine_id)}/v1/sessions"

        try:
            resp = await self.client.post(
                url, json={}, headers=self._headers(machine_id), timeout=15.0
            )
            resp.raise_for_status()
            return resp.json()
        except httpx.HTTPStatusError as e:
            body = e.response.text[:500] if e.response else "no response"
            raise RuntimeError(
                f"Steel API {e.response.status_code} on {machine_id or machine_ip}: {body}"
            ) from e
        except httpx.ConnectError as e:
            raise RuntimeError(
                f"Cannot connect to Steel on {machine_id or machine_ip} ({url}): {e}"
            ) from e
        except httpx.TimeoutException as e:
            raise RuntimeError(
                f"Steel timeout on {machine_id or machine_ip} ({url})"
            ) from e

    async def delete_steel_session(
        self,
        machine_ip: str,
        steel_session_id: str,
        machine_id: str | None = None,
    ) -> None:
        """Delete a Steel Browser session."""
        url = f"{self._base_url(machine_ip, machine_id)}/v1/sessions/{steel_session_id}"

        try:
            resp = await self.client.delete(
                url, headers=self._headers(machine_id), timeout=10.0
            )
            resp.raise_for_status()
        except Exception as e:
            logger.warning(f"Failed to delete steel session {steel_session_id}: {e}")

    async def get_steel_session(
        self,
        machine_ip: str,
        steel_session_id: str,
        machine_id: str | None = None,
    ) -> dict | None:
        """Get Steel Browser session details."""
        url = f"{self._base_url(machine_ip, machine_id)}/v1/sessions/{steel_session_id}"

        try:
            resp = await self.client.get(
                url, headers=self._headers(machine_id), timeout=10.0
            )
            resp.raise_for_status()
            return resp.json()
        except Exception:
            return None
