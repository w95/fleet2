"""Fly.io Machines API client service."""

import logging

import httpx

from app.config import settings

logger = logging.getLogger(__name__)

# Seconds Fly waits after SIGTERM before it kills a stopping machine.
DEFAULT_STOP_KILL_TIMEOUT = 10

# Fly's ``steel_health`` check on every browser machine (``create_machine``):
# how often Fly evaluates it, how long one evaluation may take, and how long
# after a start Fly holds off. Real Fly reported it ``critical`` while the
# browser booted, grace period or not, ``passing`` about 7 seconds after the
# start, and ``warning`` ("the machine hasn't started") on a stopped machine.
# Starts wait for it to pass (``phases.fly_health_probe``); the dead
# watcher's boot grace (``dead_watcher.BOOT_GRACE_SECONDS``) is built from
# these. Changing them affects only machines created afterwards.
STEEL_HEALTH_INTERVAL_SECONDS = 10
STEEL_HEALTH_TIMEOUT_SECONDS = 5
STEEL_HEALTH_GRACE_SECONDS = 30

# Fly's ``chrome_cdp`` check: an HTTP GET of a Steel route that needs the
# browser. Steel's API answers on port 3000 (``/v1/health`` included) about
# 7 seconds after the start, before it launches Chromium; a session's
# WebSocket works only once Chromium is up, about 28 seconds after the start.
# Measured inside a booting machine on real Fly, this route answers 500
# until then and 200 from the same second the WebSocket upgrade answers 101
# (``/v1/sessions/current/context`` behaves the same).
#
# Not a TCP check of Chromium's DevTools port 9222: that was tried on real
# Fly and never passed. Chromium binds the port to 127.0.0.1 only, whatever
# ``--remote-debugging-address`` says, and Fly's checker connects to the
# machine's own address, where the port is refused.
#
# Same interval, timeout and grace period as ``steel_health``, values Fly is
# known to accept on these machines; a shorter interval would ready a
# machine sooner but is not verified here. Applies to machines created
# after this change only.
CHROME_CDP_PATH = "/v1/sessions/current/live-details"
CHROME_CDP_INTERVAL_SECONDS = STEEL_HEALTH_INTERVAL_SECONDS
CHROME_CDP_TIMEOUT_SECONDS = STEEL_HEALTH_TIMEOUT_SECONDS
CHROME_CDP_GRACE_SECONDS = STEEL_HEALTH_GRACE_SECONDS


class FlyResponseError(Exception):
    """Fly answered with a success status but a body that is not what the
    call promises. Callers treat it like any other failed call: it says
    nothing about the machine."""


def _json(resp: httpx.Response):
    try:
        return resp.json()
    except ValueError as e:
        raise FlyResponseError(f"Fly answered {resp.status_code} with no JSON body") from e


class MachineService:
    """Manages Fly.io machine lifecycle via Machines API."""

    def __init__(self, http_client: httpx.AsyncClient | None = None):
        self._client = http_client
        self._base_url = settings.fly_api_base_url
        self._app = settings.fly_browser_app
        self._token = settings.fly_api_token

    @property
    def client(self) -> httpx.AsyncClient:
        if self._client is None:
            raise RuntimeError("HTTP client not initialized")
        return self._client

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self._token}",
            "Content-Type": "application/json",
        }

    def _url(self, path: str) -> str:
        return f"{self._base_url}/apps/{self._app}/{path}"

    async def create_machine(
        self,
        region: str | None = None,
        image: str | None = None,
        name: str | None = None,
        size: str | None = None,
        memory_mb: int | None = None,
    ) -> dict:
        """Create a new Fly machine."""
        region = region or settings.default_region
        image = image or settings.browser_image
        size = size or settings.machine_size
        memory_mb = memory_mb or settings.machine_memory_mb

        # Parse cpu_kind and cpus from size string like "shared-cpu-2x"
        cpu_kind = "shared"
        cpus = 2
        if size:
            parts = size.split("-")
            if len(parts) >= 3:
                cpu_kind = parts[0]
                cpus_str = parts[2].rstrip("x")
                try:
                    cpus = int(cpus_str)
                except ValueError:
                    cpus = 2

        env = {}
        if settings.use_browser_proxy:
            env["USE_SSL"] = "true"

        payload = {
            "region": region,
            "config": {
                "image": image,
                "auto_destroy": False,
                "restart": {"policy": "no"},
                "env": env,
                "guest": {
                    "cpu_kind": cpu_kind,
                    "cpus": cpus,
                    "memory_mb": memory_mb,
                },
                "services": [
                    {
                        "ports": [
                            {"port": 443, "handlers": ["tls", "http"]},
                            {"port": 80, "handlers": ["http"]},
                        ],
                        "protocol": "tcp",
                        "internal_port": settings.steel_port,
                    }
                ],
                "checks": {
                    "steel_health": {
                        "type": "http",
                        "port": settings.steel_port,
                        "method": "GET",
                        "path": "/v1/health",
                        "interval": f"{STEEL_HEALTH_INTERVAL_SECONDS}s",
                        "timeout": f"{STEEL_HEALTH_TIMEOUT_SECONDS}s",
                        "grace_period": f"{STEEL_HEALTH_GRACE_SECONDS}s",
                    },
                    "chrome_cdp": {
                        "type": "http",
                        "port": settings.steel_port,
                        "method": "GET",
                        "path": CHROME_CDP_PATH,
                        "interval": f"{CHROME_CDP_INTERVAL_SECONDS}s",
                        "timeout": f"{CHROME_CDP_TIMEOUT_SECONDS}s",
                        "grace_period": f"{CHROME_CDP_GRACE_SECONDS}s",
                    },
                },
            },
        }

        if name:
            payload["name"] = name

        resp = await self.client.post(
            self._url("machines"),
            json=payload,
            headers=self._headers(),
            timeout=30.0,
        )
        resp.raise_for_status()
        return resp.json()

    async def update_machine(
        self, machine_id: str, config: dict, *, skip_launch: bool = False
    ) -> dict:
        """Update a machine's configuration.

        With ``skip_launch`` Fly applies the update without starting the
        machine; it ends up ``stopped`` (Fly's Machines API documentation).
        Not allowed for spot machines.
        """
        body: dict = {"config": config}
        if skip_launch:
            body["skip_launch"] = True
        resp = await self.client.post(
            self._url(f"machines/{machine_id}"),
            json=body,
            headers=self._headers(),
            timeout=30.0,
        )
        resp.raise_for_status()
        return resp.json()

    async def start_machine(self, machine_id: str) -> None:
        """Start a stopped machine."""
        resp = await self.client.post(
            self._url(f"machines/{machine_id}/start"),
            headers=self._headers(),
            timeout=30.0,
        )
        resp.raise_for_status()

    async def stop_machine(
        self, machine_id: str, kill_timeout: int = DEFAULT_STOP_KILL_TIMEOUT
    ) -> None:
        """Ask Fly to stop a running machine.

        Fly sends SIGTERM, then SIGKILL after ``kill_timeout`` seconds.
        Without a timeout Chromium can take over 90 seconds to exit on its
        own. A successful call means Fly accepted the stop, not that the
        machine has stopped.
        """
        resp = await self.client.post(
            self._url(f"machines/{machine_id}/stop"),
            json={"timeout": f"{kill_timeout}s"},
            headers=self._headers(),
            timeout=30.0,
        )
        resp.raise_for_status()

    async def destroy_machine(self, machine_id: str) -> None:
        """Delete/destroy a machine permanently.

        A 404 means the machine no longer exists, which is the outcome asked
        for, so it counts as success. Any other error status raises.
        """
        resp = await self.client.delete(
            self._url(f"machines/{machine_id}"),
            headers=self._headers(),
            params={"force": "true"},
            timeout=30.0,
        )
        if resp.status_code == 404:
            logger.info(f"Machine {machine_id} was already gone from Fly (404)")
            return
        resp.raise_for_status()

    async def get_machine(self, machine_id: str) -> dict:
        """Get machine details and state."""
        resp = await self.client.get(
            self._url(f"machines/{machine_id}"),
            headers=self._headers(),
            timeout=10.0,
        )
        resp.raise_for_status()
        return resp.json()

    async def find_machine(self, machine_id: str) -> dict | None:
        """Get one machine, or None when Fly answers 404: the only answer
        that means the machine does not exist.

        A success must be a JSON object for the machine asked for (same
        ``id``) with a non-empty ``state`` string; anything else raises
        ``FlyResponseError``. Any other error status raises
        ``httpx.HTTPStatusError``.
        """
        resp = await self.client.get(
            self._url(f"machines/{machine_id}"),
            headers=self._headers(),
            timeout=10.0,
        )
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        data = _json(resp)
        if not isinstance(data, dict):
            raise FlyResponseError(
                f"Fly answered {resp.status_code} for machine {machine_id} "
                f"with {type(data).__name__}, not a machine"
            )
        if data.get("id") != machine_id:
            raise FlyResponseError(
                f"Fly answered for machine {data.get('id')!r} when asked "
                f"for {machine_id}"
            )
        state = data.get("state")
        if not isinstance(state, str) or not state:
            raise FlyResponseError(f"Fly gave machine {machine_id} no state")
        return data

    async def list_machines(self) -> list[dict]:
        """List all machines in the app.

        A success must be a JSON array; anything else raises
        ``FlyResponseError``. Entries are returned as Fly sent them; callers
        use only entries that are objects with a string ``id``.
        """
        resp = await self.client.get(
            self._url("machines"),
            headers=self._headers(),
            timeout=15.0,
        )
        resp.raise_for_status()
        data = _json(resp)
        if not isinstance(data, list):
            raise FlyResponseError(
                f"Fly answered {resp.status_code} for the machine list "
                f"with {type(data).__name__}, not a list"
            )
        return data

    async def wait_for_state(
        self, machine_id: str, state: str, timeout: int = 60
    ) -> bool:
        """Wait for a machine to reach a specific state."""
        try:
            resp = await self.client.get(
                self._url(f"machines/{machine_id}/wait"),
                params={"state": state, "timeout": timeout},
                headers=self._headers(),
                timeout=float(timeout + 5),
            )
            resp.raise_for_status()
            return True
        except (httpx.TimeoutException, httpx.HTTPStatusError):
            return False

    async def set_metadata(
        self, machine_id: str, key: str, value: str
    ) -> None:
        """Set metadata on a machine."""
        resp = await self.client.post(
            self._url(f"machines/{machine_id}/metadata/{key}"),
            json={"value": value},
            headers=self._headers(),
            timeout=10.0,
        )
        resp.raise_for_status()

    async def cordon(self, machine_id: str) -> None:
        """Stop routing traffic to a machine."""
        resp = await self.client.post(
            self._url(f"machines/{machine_id}/cordon"),
            headers=self._headers(),
            timeout=10.0,
        )
        resp.raise_for_status()

    async def uncordon(self, machine_id: str) -> None:
        """Resume routing traffic to a machine."""
        resp = await self.client.post(
            self._url(f"machines/{machine_id}/uncordon"),
            headers=self._headers(),
            timeout=10.0,
        )
        resp.raise_for_status()
