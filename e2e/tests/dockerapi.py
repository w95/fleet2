"""The Docker Engine API, over the socket mounted into the runner, limited
to this project's containers: every call names a container by its compose
service and is refused unless the container carries the project's label.
Other software runs containers on the same engine; this never touches them.
"""

import json
import os
import struct
import time

import httpx

PROJECT = os.environ.get("E2E_PROJECT", "fleet-e2e")
SOCKET = os.environ.get("DOCKER_SOCKET", "/var/run/docker.sock")
PROJECT_LABEL = "com.docker.compose.project"
SERVICE_LABEL = "com.docker.compose.service"


def available() -> bool:
    return os.path.exists(SOCKET)


class Docker:
    def __init__(self) -> None:
        self.http = httpx.Client(
            transport=httpx.HTTPTransport(uds=SOCKET), base_url="http://docker", timeout=60.0
        )

    # --- finding this project's containers ---

    def containers(self) -> dict[str, dict]:
        """This project's containers, by service, the latest one per service."""
        filters = json.dumps({"label": [f"{PROJECT_LABEL}={PROJECT}"]})
        r = self.http.get("/containers/json", params={"all": "1", "filters": filters})
        r.raise_for_status()
        found: dict[str, dict] = {}
        for c in sorted(r.json(), key=lambda c: c["Created"]):
            labels = c.get("Labels") or {}
            if labels.get(PROJECT_LABEL) != PROJECT:
                continue
            service = labels.get(SERVICE_LABEL)
            if service and labels.get("com.docker.compose.oneoff", "False") != "True":
                found[service] = c
        return found

    def _id(self, service: str) -> str:
        c = self.containers().get(service)
        if c is None:
            raise LookupError(f"no {PROJECT} container for service {service}")
        return c["Id"]

    def _ours(self, container_id: str) -> dict:
        info = self.http.get(f"/containers/{container_id}/json")
        info.raise_for_status()
        data = info.json()
        if (data["Config"].get("Labels") or {}).get(PROJECT_LABEL) != PROJECT:
            raise PermissionError(f"container {container_id} is not part of {PROJECT}")
        return data

    # --- reading ---

    def inspect(self, service: str) -> dict:
        return self._ours(self._id(service))

    def running(self, service: str) -> bool:
        c = self.containers().get(service)
        return bool(c) and c["State"] == "running"

    def logs(self, service_or_id: str, *, is_id: bool = False) -> str:
        container_id = service_or_id if is_id else self._id(service_or_id)
        self._ours(container_id)
        r = self.http.get(f"/containers/{container_id}/logs", params={"stdout": "1", "stderr": "1"})
        r.raise_for_status()
        return _demux(r.content)

    def exec(self, service: str, cmd: list[str]) -> str:
        container_id = self._id(service)
        self._ours(container_id)
        r = self.http.post(f"/containers/{container_id}/exec",
                           json={"Cmd": cmd, "AttachStdout": True, "AttachStderr": True})
        r.raise_for_status()
        out = self.http.post(f"/exec/{r.json()['Id']}/start", json={"Detach": False, "Tty": False})
        out.raise_for_status()
        return _demux(out.content)

    # --- acting (this project's containers only) ---

    def stop(self, service: str, timeout: int = 10) -> None:
        container_id = self._id(service)
        self._ours(container_id)
        self.http.post(f"/containers/{container_id}/stop", params={"t": str(timeout)},
                       timeout=timeout + 30).raise_for_status()

    def kill(self, service: str, signal: str = "SIGKILL") -> None:
        container_id = self._id(service)
        self._ours(container_id)
        self.http.post(f"/containers/{container_id}/kill", params={"signal": signal}).raise_for_status()

    def state(self, service: str) -> dict:
        return self.inspect(service)["State"]

    def pause(self, service: str) -> None:
        container_id = self._id(service)
        self._ours(container_id)
        self.http.post(f"/containers/{container_id}/pause").raise_for_status()

    def unpause(self, service: str) -> None:
        container_id = self._id(service)
        self._ours(container_id)
        self.http.post(f"/containers/{container_id}/unpause").raise_for_status()

    def start(self, service: str) -> None:
        container_id = self._id(service)
        self._ours(container_id)
        r = self.http.post(f"/containers/{container_id}/start")
        if r.status_code not in (204, 304):
            r.raise_for_status()

    def run_once(self, like: str, cmd: list[str], name_suffix: str, timeout: float = 120,
                 env: dict[str, str | None] | None = None) -> tuple[int, str]:
        """Run ``cmd`` in a new container with the image, environment and
        network of service ``like``'s container, labelled as part of this
        project; wait for it to exit and remove it. ``env`` changes the
        environment: a value replaces the variable, None removes it.
        Returns (exit code, output)."""
        model = self.inspect(like)
        networks = list(model["NetworkSettings"]["Networks"])
        name = f"{PROJECT}-{name_suffix}-{int(time.time() * 1000)}"
        variables = dict(e.split("=", 1) for e in model["Config"]["Env"])
        for key, value in (env or {}).items():
            if value is None:
                variables.pop(key, None)
            else:
                variables[key] = value
        r = self.http.post("/containers/create", params={"name": name}, json={
            "Image": model["Config"]["Image"],
            "Cmd": cmd,
            "Env": [f"{k}={v}" for k, v in variables.items()],
            "Labels": {PROJECT_LABEL: PROJECT, "fleet-e2e.one-off": "true"},
            "HostConfig": {"NetworkMode": networks[0]},
        })
        r.raise_for_status()
        container_id = r.json()["Id"]
        try:
            self.http.post(f"/containers/{container_id}/start").raise_for_status()
            waited = self.http.post(f"/containers/{container_id}/wait", timeout=timeout)
            waited.raise_for_status()
            return waited.json()["StatusCode"], self.logs(container_id, is_id=True)
        finally:
            self.http.delete(f"/containers/{container_id}", params={"force": "1", "v": "1"})


def _demux(raw: bytes) -> str:
    """Docker's multiplexed stdout/stderr stream (no TTY) as text."""
    out, i = [], 0
    while i + 8 <= len(raw):
        kind, size = raw[i], struct.unpack(">I", raw[i + 4:i + 8])[0]
        if kind not in (0, 1, 2):
            return raw.decode(errors="replace")  # not multiplexed
        out.append(raw[i + 8:i + 8 + size])
        i += 8 + size
    return b"".join(out).decode(errors="replace")
