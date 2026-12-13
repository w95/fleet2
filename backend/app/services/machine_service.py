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
# It is liveness only: Steel answers /v1/health before it launches Chromium,
# so starts wait for ``browser_ready`` instead. The dead watcher's boot grace
# (``phases.BOOT_GRACE_SECONDS``) is built from these. Changing them affects
# only machines created afterwards.
STEEL_HEALTH_INTERVAL_SECONDS = 10
STEEL_HEALTH_TIMEOUT_SECONDS = 5
STEEL_HEALTH_GRACE_SECONDS = 30

# The readiness probe a start waits for (``browser_ready``): run inside the
# machine through Fly's Machines exec API, it makes the very request a
# session's WebSocket makes, an upgrade against Steel on 127.0.0.1:3000, and
# prints READY (exit 0) once Steel answers 101. Before Steel listens it
# prints ``ERR ECONNREFUSED`` (exit 4); while Steel is up but Chromium is not,
# ``ERR ECONNRESET`` (exit 4); seen on real Fly, READY came 25 to 28 seconds
# after the boot. It needs no network path from the control plane, ignores
# the cordon, and runs no script in any page. ``node`` is there: the Steel
# image is a Node application. The key is RFC 6455's sample nonce. The
# script gives up on its request after ``timeout_ms`` (exit 5).
def ready_probe_script(timeout_ms: int) -> str:
    return (
        'const h=require("http");const q=h.request({host:"127.0.0.1",port:3000,path:"/",'
        f'timeout:{timeout_ms},headers:{{Connection:"Upgrade",Upgrade:"websocket",'
        '"Sec-WebSocket-Version":"13","Sec-WebSocket-Key":"dGhlIHNhbXBsZSBub25jZQ=="}});'
        'q.on("upgrade",(r,s)=>{s.destroy();console.log("READY");process.exit(0)});'
        'q.on("response",r=>{console.log("HTTP",r.statusCode);process.exit(3)});'
        'q.on("error",e=>{console.log("ERR",e.code);process.exit(4)});'
        'q.on("timeout",()=>{console.log("TIMEOUT");process.exit(5)});q.end()'
    )


READY_PROBE_SCRIPT = ready_probe_script(3000)
READY_PROBE_COMMAND = ["node", "-e", READY_PROBE_SCRIPT]

# The probe script's own "not ready" exits (above): Steel answered the
# upgrade with an HTTP response (3), the socket failed: refused or reset (4),
# the request timed out (5). Only these, and Fly's 408, mean "not ready"
# (for an assigned machine's look, 408 is unknown: ``assigned_browser_ready``);
# any other non-zero exit (126 or 127 if ``node`` is missing or not
# runnable, say) or an exit by signal says nothing about the browser.
PROBE_EXIT_HTTP_RESPONSE = 3
PROBE_EXIT_SOCKET_ERROR = 4
PROBE_EXIT_TIMEOUT = 5
PROBE_NOT_READY_EXITS = frozenset(
    {PROBE_EXIT_HTTP_RESPONSE, PROBE_EXIT_SOCKET_ERROR, PROBE_EXIT_TIMEOUT}
)

# The exec's own timeout (Fly answers 408 ``deadline_exceeded`` past it), and
# the HTTP client's around the call.
READY_EXEC_TIMEOUT_SECONDS = 5
READY_EXEC_HTTP_SECONDS = READY_EXEC_TIMEOUT_SECONDS + 3

# The same probe as the dead watcher runs it on an assigned machine
# (``assigned_browser_ready``), slower to give up: a frozen browser never
# answers, a busy one (a shared CPU throttled after heavy work, node slow to
# start) eventually does, so a look that ends a session must not mistake
# slow for hung. The script waits 10 seconds for the upgrade, the exec 12
# (real Fly accepts it: ``sleep 8`` under a 12-second timeout answered 200
# after 8.1 seconds), the HTTP client 15.
ASSIGNED_PROBE_REQUEST_SECONDS = 10
ASSIGNED_PROBE_SCRIPT = ready_probe_script(ASSIGNED_PROBE_REQUEST_SECONDS * 1000)
ASSIGNED_PROBE_COMMAND = ["node", "-e", ASSIGNED_PROBE_SCRIPT]
ASSIGNED_EXEC_TIMEOUT_SECONDS = 12
ASSIGNED_EXEC_HTTP_SECONDS = ASSIGNED_EXEC_TIMEOUT_SECONDS + 3
assert ASSIGNED_PROBE_REQUEST_SECONDS < ASSIGNED_EXEC_TIMEOUT_SECONDS

for _script in (READY_PROBE_SCRIPT, ASSIGNED_PROBE_SCRIPT):
    assert all(f"process.exit({code})" in _script for code in PROBE_NOT_READY_EXITS)

# What one run of the probe found (``MachineService._probe``).
PROBE_READY = "ready"
PROBE_NOT_READY = "not_ready"  # the script ran and said so (exit 3, 4, 5)
PROBE_SLOW = "slow"  # Fly's 408: the script did not finish within the exec's timeout


class ReadinessUnknown(Exception):
    """The readiness probe's exec call did not answer the question (another
    status, a body in another shape): it says nothing about the browser, so
    no machine may be judged on it."""


class FlyResponseError(Exception):
    """Fly answered with a success status but a body that is not what the
    call promises. Callers treat it like any other failed call: it says
    nothing about the machine."""


# Characters of a Fly error answer's body kept in a log line
# (``fly_answer``). Fly's error bodies are short JSON, ``{"error": "..."}``.
FLY_ERROR_BODY_CHARS = 500


def fly_answer(exc: BaseException) -> str | None:
    """One line for the logs giving Fly's reason for a refused call, or None.

    When ``exc``, or anything that caused it (``raise ... from``, as
    ``phases.bounded_fly`` wraps a failed call in ``FlyCallFailed``), is an
    error answer from Fly (``httpx.HTTPStatusError``):
    ``Fly answered 422 Unprocessable Entity: {"error": "..."}``, the body's
    non-printable characters (control characters such as ESC, which a
    terminal would act on) replaced by spaces, its whitespace collapsed to
    single spaces and the result cut at ``FLY_ERROR_BODY_CHARS``. The chain
    is followed as Python prints it: ``__cause__``, else ``__context__``
    unless suppressed (``raise ... from None``). Only the response is read:
    the request, whose headers carry the Fly API token, is never put in the
    line."""
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, httpx.HTTPStatusError):
            resp = current.response
            try:
                text = "".join(c if c.isprintable() else " " for c in resp.text)
                body = " ".join(text.split())
            except Exception:  # a streamed body never read, say
                body = ""
            if len(body) > FLY_ERROR_BODY_CHARS:
                body = body[:FLY_ERROR_BODY_CHARS] + "..."
            reason = f"{resp.status_code} {resp.reason_phrase}".strip()
            return f"Fly answered {reason}: {body or '(no body)'}"
        if current.__cause__ is not None:
            current = current.__cause__
        elif current.__suppress_context__:
            current = None
        else:
            current = current.__context__
    return None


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
                    }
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

    async def exec_command(
        self,
        machine_id: str,
        command: list[str],
        timeout: int,
        http_seconds: float = READY_EXEC_HTTP_SECONDS,
    ) -> httpx.Response:
        """Run ``command`` inside a machine (Fly's Machines exec API) and
        answer Fly's response as it is: 200 with ``stdout``, ``stderr``,
        ``exit_code`` and ``exit_signal`` once the command ends; 408
        ``deadline_exceeded`` when it runs past ``timeout`` seconds. The HTTP
        call is bounded by ``http_seconds``."""
        return await self.client.post(
            self._url(f"machines/{machine_id}/exec"),
            json={"command": command, "timeout": timeout},
            headers=self._headers(),
            timeout=float(http_seconds),
        )

    async def browser_ready(self, machine_id: str) -> bool:
        """Whether a session's WebSocket would work on this machine now, by
        the readiness probe (``READY_PROBE_COMMAND``) run inside it. Three
        answers:

        * True, ready: 200 with an integer exit code of 0 and ``READY`` on
          stdout.
        * False, not ready: 200 with one of the probe script's own exit codes
          (``PROBE_NOT_READY_EXITS``: 3, 4, 5; Steel or Chromium not up, the
          probe ran and said so), or 408 (the probe ran past its own
          timeout).
        * ``ReadinessUnknown`` raised: anything else (another status such as
          500, 429, 401 or 412; a body in another shape; any other exit
          code, such as 126 or 127 if ``node`` cannot run; an exit by signal;
          an exit code of 0 without ``READY``). Fly or the machine did not
          answer the question, so it says nothing about the browser. A
          transport error raises too.
        """
        found = await self._probe(
            machine_id, READY_PROBE_COMMAND, READY_EXEC_TIMEOUT_SECONDS, READY_EXEC_HTTP_SECONDS
        )
        return found == PROBE_READY

    async def assigned_browser_ready(self, machine_id: str) -> bool:
        """The readiness probe as the dead watcher runs it on an assigned
        machine, where a "not ready" counts towards ending a session: the
        slower script and exec (``ASSIGNED_PROBE_COMMAND``, 10 seconds;
        ``ASSIGNED_EXEC_TIMEOUT_SECONDS``, 12; the HTTP call 15). True ready,
        False only when the script ran and said not ready (exit 3, 4, 5).
        Fly's 408 (the script did not even finish within the exec's
        timeout) says the machine or Fly's exec path is slow, not that the
        browser is hung, so it raises ``ReadinessUnknown`` here; otherwise
        as ``browser_ready``."""
        found = await self._probe(
            machine_id,
            ASSIGNED_PROBE_COMMAND,
            ASSIGNED_EXEC_TIMEOUT_SECONDS,
            ASSIGNED_EXEC_HTTP_SECONDS,
        )
        if found == PROBE_SLOW:
            raise ReadinessUnknown(
                f"exec on machine {machine_id} answered 408: the probe did not finish "
                f"within {ASSIGNED_EXEC_TIMEOUT_SECONDS}s"
            )
        return found == PROBE_READY

    async def _probe(
        self, machine_id: str, command: list[str], timeout: int, http_seconds: float
    ) -> str:
        """Run a readiness probe and say what it found: ``PROBE_READY``,
        ``PROBE_NOT_READY`` (the script's own exits), ``PROBE_SLOW`` (Fly's
        408); ``ReadinessUnknown`` (or a transport error) for anything else,
        as ``browser_ready`` describes."""
        resp = await self.exec_command(machine_id, command, timeout, http_seconds)
        if resp.status_code == 408:
            return PROBE_SLOW
        if resp.status_code != 200:
            raise ReadinessUnknown(
                f"exec on machine {machine_id} answered {resp.status_code}"
            )
        try:
            body = resp.json()
        except ValueError as e:
            raise ReadinessUnknown(f"exec on machine {machine_id} answered no JSON") from e
        exit_code = body.get("exit_code") if isinstance(body, dict) else None
        if not isinstance(exit_code, int) or isinstance(exit_code, bool):
            raise ReadinessUnknown(
                f"exec on machine {machine_id} answered a body without an exit code"
            )
        exit_signal = body.get("exit_signal", 0)
        if exit_signal not in (0, None) or isinstance(exit_signal, bool):
            raise ReadinessUnknown(
                f"exec on machine {machine_id} ended by signal {exit_signal!r}"
            )
        if exit_code in PROBE_NOT_READY_EXITS:
            return PROBE_NOT_READY
        if exit_code != 0:
            raise ReadinessUnknown(
                f"exec on machine {machine_id} exited {exit_code}, not one of the "
                f"probe's own codes"
            )
        stdout = body.get("stdout")
        if isinstance(stdout, str) and stdout.strip() == "READY":
            return PROBE_READY
        raise ReadinessUnknown(
            f"exec on machine {machine_id} exited 0 without READY ({stdout!r})"
        )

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
