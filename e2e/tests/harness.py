"""Clients for everything the end-to-end tests talk to, on the compose
network: the control plane (both instances), the proxy, the fake Fly, the
fake browser and the database. Plus ``wait_until``, the one way the tests
wait: poll with a deadline, never a fixed sleep.
"""

import os
import socket
import time
from collections.abc import Callable
from typing import Any

import httpx
import psycopg
from psycopg.rows import dict_row
from websockets.sync.client import connect as ws_connect

CONTROL = "http://control:8080"
CONTROL2 = "http://control2:8080"
PROXY_HOST, PROXY_PORT = "proxy", 8080
FAKEFLY = "http://fakefly:4280"
FAKEBROWSER = "http://fakebrowser:3000"

DOMAIN = os.environ.get("E2E_DOMAIN", "e2e.test")
KEY_A, KEY_B = os.environ.get("E2E_API_KEYS", "e2e-key-alpha,e2e-key-beta").split(",")
ADMIN = os.environ.get("E2E_ADMIN_TOKEN", "e2e-admin-token")
INTERNAL = os.environ.get("E2E_INTERNAL_TOKEN", "e2e-internal-token")
FLY_TOKEN = os.environ.get("E2E_FLY_TOKEN", "e2e-fly-token")
DATABASE_URL = os.environ.get(
    "E2E_DATABASE_URL", "postgresql://fleet:fleet@postgres:5432/fleet_e2e_test"
)
APP = "fleet-browsers"

# The pool docker-compose.yml seeds.
DESIRED = 3
WARM_MIN = 1

HSTS = "max-age=31536000"

# Strings that must never reach an API client: where Fly is, the app's name
# on Fly, secrets, Python internals.
INTERNALS = (
    "fakefly",
    "4280",
    "/v1/apps",
    "machines.dev",
    "_api.internal",
    "http://",
    "Traceback",
    "httpx",
    "HTTPStatusError",
    FLY_TOKEN,
    INTERNAL,
    ADMIN,
)

IN_FLIGHT = {"provisioning", "starting", "stopping", "destroying"}


class TimedOut(AssertionError):
    pass


def wait_until(
    predicate: Callable[[], Any],
    timeout: float,
    *,
    what: str,
    interval: float = 0.5,
) -> Any:
    """Call ``predicate`` until it returns something truthy, and return
    that. Fails after ``timeout`` seconds with the last value it returned
    (or raised)."""
    deadline = time.monotonic() + timeout
    last: Any = None
    while True:
        try:
            value = predicate()
        except Exception as e:  # noqa: BLE001 - reported if it never passes
            value, last = None, f"raised {e!r}"
        else:
            if value:
                return value
            last = value
        if time.monotonic() >= deadline:
            raise TimedOut(f"{what}: not within {timeout:.0f}s; last saw {last!r}")
        time.sleep(interval)


def ip_of(host: str) -> str | None:
    try:
        return socket.gethostbyname(host)
    except OSError:
        return None


# --- The control plane ---


class Control:
    """One control-plane instance."""

    def __init__(self, base: str = CONTROL) -> None:
        self.base = base
        self.http = httpx.Client(base_url=base, timeout=90.0)

    def get(self, path: str, token: str | None = None, headers: dict | None = None, **kw) -> httpx.Response:
        return self.http.get(path, headers={**_auth(token), **(headers or {})}, **kw)

    def post(self, path: str, token: str | None = None, headers: dict | None = None, **kw) -> httpx.Response:
        return self.http.post(path, headers={**_auth(token), **(headers or {})}, **kw)

    def patch(self, path: str, token: str | None = None, headers: dict | None = None, **kw) -> httpx.Response:
        return self.http.patch(path, headers={**_auth(token), **(headers or {})}, **kw)

    def delete(self, path: str, token: str | None = None, headers: dict | None = None, **kw) -> httpx.Response:
        return self.http.delete(path, headers={**_auth(token), **(headers or {})}, **kw)

    # Public API
    def create(self, key: str = KEY_A, ttl: int | None = None, **body) -> httpx.Response:
        if ttl is not None:
            body["ttl"] = ttl
        return self.post("/sessions", key, json=body)

    def create_ok(self, key: str = KEY_A, ttl: int | None = None) -> dict:
        r = self.create(key, ttl)
        assert r.status_code == 200, (r.status_code, r.text)
        return r.json()

    def release(self, session_id: str, key: str = KEY_A) -> httpx.Response:
        return self.delete(f"/sessions/{session_id}", key)

    def extend(self, session_id: str, by: int, key: str = KEY_A) -> httpx.Response:
        return self.patch(f"/sessions/{session_id}/extend", key, json={"extend_by": by})

    def session(self, session_id: str, key: str = KEY_A) -> httpx.Response:
        return self.get(f"/sessions/{session_id}", key)

    def resolve(self, session_id: str, token: str | None = INTERNAL) -> httpx.Response:
        return self.get(f"/internal/resolve/{session_id}", token)

    def healthy(self) -> bool:
        try:
            return self.http.get("/health", timeout=3).status_code == 200
        except httpx.HTTPError:
            return False


def _auth(token: str | None) -> dict:
    return {"Authorization": f"Bearer {token}"} if token else {}


# --- The proxy ---


def proxy_get(subdomain: str, path: str = "/", headers: dict | None = None,
              timeout: float = 30.0, **kw) -> httpx.Response:
    """A request to the proxy for ``{subdomain}.{DOMAIN}``."""
    h = {"Host": f"{subdomain}.{DOMAIN}"}
    h.update(headers or {})
    return httpx.get(f"http://{PROXY_HOST}:{PROXY_PORT}{path}", headers=h, timeout=timeout, **kw)


def proxy_healthy() -> bool:
    """The proxy's own health answer (any host outside the domain)."""
    try:
        return httpx.get(f"http://{PROXY_HOST}:{PROXY_PORT}/", timeout=3).status_code == 200
    except httpx.HTTPError:
        return False


def proxy_ws(subdomain: str, path: str = "/"):
    """A WebSocket to the proxy for ``{subdomain}.{DOMAIN}``: the URI names
    the session's host, the socket goes to the proxy."""
    sock = socket.create_connection((PROXY_HOST, PROXY_PORT), timeout=10)
    return ws_connect(f"ws://{subdomain}.{DOMAIN}{path}", sock=sock, open_timeout=10)


# --- The fake Fly ---


class FakeFly:
    def __init__(self) -> None:
        self.http = httpx.Client(base_url=FAKEFLY, timeout=30.0)

    def machines(self, include_destroyed: bool = False) -> list[dict]:
        ms = self.http.get("/_fake/machines").json()
        return ms if include_destroyed else [m for m in ms if m["state"] != "destroyed"]

    def machine(self, machine_id: str) -> dict:
        r = self.http.get(f"/_fake/machines/{machine_id}")
        r.raise_for_status()
        return r.json()

    def state(self, machine_id: str) -> str:
        return self.machine(machine_id)["state"]

    def seq(self) -> int:
        return self.http.get("/_fake/seq").json()["seq"]

    def calls(self, since: int = 0) -> list[dict]:
        return self.http.get("/_fake/calls", params={"since": since}).json()

    def fault(self, endpoint: str, *, mode: str = "status", status: int = 500,
              count: int = 1, seconds: float = 60, machine_id: str | None = None) -> dict:
        r = self.http.post("/_fake/faults", json={
            "endpoint": endpoint, "mode": mode, "status": status, "count": count,
            "seconds": seconds, "machine_id": machine_id,
        })
        r.raise_for_status()
        return r.json()

    def faults(self) -> list[dict]:
        return self.http.get("/_fake/faults").json()

    def clear_faults(self) -> None:
        self.http.delete("/_fake/faults").raise_for_status()

    def vanish(self, machine_id: str, as_destroyed: bool = False) -> dict:
        r = self.http.post(f"/_fake/machines/{machine_id}/vanish",
                           params={"as": "destroyed"} if as_destroyed else {})
        r.raise_for_status()
        return r.json()

    def force_state(self, machine_id: str, state: str) -> dict:
        r = self.http.post(f"/_fake/machines/{machine_id}/state", json={"state": state})
        r.raise_for_status()
        return r.json()

    def set_health(self, machine_id: str, status: str) -> dict:
        r = self.http.post(f"/_fake/machines/{machine_id}/health", json={"status": status})
        r.raise_for_status()
        return r.json()

    def chromium(self, machine_id: str, mode: str, **extra) -> dict:
        """Hang (``hung``) or crash (``crashed``, ``seconds=``) the machine's
        Chromium while Steel stays up, or restore it (``alive``)."""
        r = self.http.post(f"/_fake/machines/{machine_id}/chromium", json={"mode": mode, **extra})
        r.raise_for_status()
        return r.json()

    def timing(self, machine_id: str, **spans: list[float]) -> dict:
        r = self.http.post(f"/_fake/machines/{machine_id}/timing", json=spans)
        r.raise_for_status()
        return r.json()

    def plant(self, **body) -> dict:
        r = self.http.post("/_fake/plant", json=body)
        r.raise_for_status()
        return r.json()

    def assumptions(self) -> list[str]:
        return self.http.get("/_fake/assumptions").json()

    # The real API, as the control plane calls it.
    def api(self, method: str, path: str, **kw) -> httpx.Response:
        headers = kw.pop("headers", {"Authorization": f"Bearer {FLY_TOKEN}"})
        return self.http.request(method, f"/v1/apps/{APP}{path}", headers=headers, **kw)


def history_states(machine: dict) -> list[str]:
    return [state for _, state in machine["history"]]


def entered_at(machine: dict, state: str, after: float = 0.0) -> float | None:
    """When the fake machine last entered ``state`` at or after ``after``
    (wall clock), or None."""
    times = [t for t, s in machine["history"] if s == state and t >= after]
    return times[-1] if times else None


# --- The fake browser ---


class FakeBrowser:
    def __init__(self) -> None:
        self.http = httpx.Client(base_url=FAKEBROWSER, timeout=10.0)

    def requests(self, since: int = 0) -> list[dict]:
        return self.http.get("/_fake/requests", params={"since": since}).json()

    def last_seq(self) -> int:
        seen = self.requests()
        return seen[-1]["seq"] if seen else 0


# --- The database ---


class Db:
    def __init__(self, url: str = DATABASE_URL) -> None:
        self.url = url

    def query(self, sql: str, *args) -> list[dict]:
        with psycopg.connect(self.url, autocommit=True, row_factory=dict_row, connect_timeout=5) as conn:
            return conn.execute(sql, args).fetchall()

    def one(self, sql: str, *args) -> dict | None:
        rows = self.query(sql, *args)
        return rows[0] if rows else None

    def execute(self, sql: str, *args) -> None:
        with psycopg.connect(self.url, autocommit=True, connect_timeout=5) as conn:
            conn.execute(sql, args)

    def machines(self, include_destroyed: bool = False) -> list[dict]:
        rows = self.query("SELECT * FROM machines ORDER BY id")
        return rows if include_destroyed else [r for r in rows if r["pool"] != "destroyed"]

    def machine(self, machine_id: str) -> dict | None:
        return self.one("SELECT * FROM machines WHERE id = %s", machine_id)

    def session(self, session_id: str) -> dict | None:
        return self.one("SELECT * FROM sessions WHERE id = %s", session_id)

    def live_sessions(self) -> list[dict]:
        return self.query("SELECT * FROM sessions WHERE status = 'live' ORDER BY created_at")

    def pool_config(self) -> dict:
        return self.one("SELECT * FROM pool_config WHERE id = 1")

    def set_pool_config(self, **values) -> None:
        sets = ", ".join(f"{k} = %s" for k in values)
        self.execute(f"UPDATE pool_config SET {sets} WHERE id = 1", *values.values())

    def lease(self) -> dict | None:
        return self.one(
            "SELECT holder, expires_at, expires_at > (now() AT TIME ZONE 'utc') AS valid "
            "FROM worker_leases WHERE name = 'workers'"
        )

    def counts(self) -> dict[str, int]:
        rows = self.query("SELECT pool, count(*) AS n FROM machines GROUP BY pool")
        return {r["pool"]: r["n"] for r in rows}

    def transitions(self, machine_id: str) -> list[dict]:
        return self.query(
            "SELECT from_state, to_state, reason, created_at FROM machine_state_transitions "
            "WHERE machine_id = %s ORDER BY id", machine_id)

    def events(self, event_type: str | None = None) -> list[dict]:
        if event_type:
            return self.query("SELECT * FROM pool_events WHERE event_type = %s ORDER BY id", event_type)
        return self.query("SELECT * FROM pool_events ORDER BY id")


def holder_service(holder: str | None) -> str | None:
    """The compose service a lease holder ID belongs to: the hostname part,
    before the random suffix."""
    if not holder:
        return None
    return holder.rsplit("-", 1)[0]
