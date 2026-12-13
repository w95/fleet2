"""Fake Fly Machines API for the end-to-end harness.

Implements the endpoints, and only the endpoints, that the control plane's
``app/services/machine_service.py`` calls, with the response shapes it reads,
under ``/v1/apps/{app}/machines``. Machines change state asynchronously, as on
Fly: a start goes through ``starting``, a stop through ``stopping``, and the
caller learns the outcome by reading the machine or waiting for a state.

It also stands in for Fly's proxy (Flycast) as far as routing goes: the fake
browser asks ``/_fake/flycast/{id}`` whether a request pinned to a machine
with ``fly-force-instance-id`` would be delivered (the machine is started and
not cordoned), and whether the machine's browser has finished booting.

The browser's boot is modelled as real Fly showed it: Fly reports a machine
``started`` about a second after a start, but Steel inside it answers
``/v1/health`` only 25 to 30 seconds later. Here a started machine's browser
boots in steps, as measured on real Fly: Steel's API (``steel_health``,
every HTTP route) answers ``FAKEFLY_STEEL_BOOT_SECONDS`` after ``started``;
Chromium's DevTools port (loopback only) opens ``FAKEFLY_BROWSER_BOOT_SECONDS``
after ``started``; a WebSocket upgrade through Steel works
``FAKEFLY_CDP_UPGRADE_SECONDS`` after that. Each check reads ``critical``
until its part is up and for ``FAKEFLY_CHECK_LAG_SECONDS`` more, as Fly
evaluates checks only every 10 seconds.

``/_fake/*`` is the harness's control API: machines and calls as recorded,
fault injection, changes behind the control plane's back, reset. It needs no
token.

Behaviour that the real API documents is followed; where the control plane
relies on something undocumented, the fake does what the code assumes and the
assumption is listed in ``ASSUMPTIONS`` (served at ``/_fake/assumptions``).
"""

import asyncio
import itertools
import json
import logging
import os
import random
import re
import secrets
import socket
import time
from datetime import datetime, timezone

from aiohttp import web

logging.basicConfig(level=logging.INFO, format="%(asctime)s fakefly %(message)s")
log = logging.getLogger("fakefly")

APP_NAME = os.environ.get("FAKEFLY_APP", "fleet-browsers")
TOKEN = os.environ.get("FAKEFLY_TOKEN", "")
BROWSER_HOST = os.environ.get("FAKEFLY_BROWSER_HOST", "fakebrowser")


def _span(name: str, default: str) -> tuple[float, float]:
    low, high = (float(x) for x in os.environ.get(name, default).split(","))
    return low, high


# Seconds a transition takes, drawn uniformly from the span each time.
BOOT_SECONDS = _span("FAKEFLY_BOOT_SECONDS", "0.5,2")  # created/stopped -> started
STOP_SECONDS = _span("FAKEFLY_STOP_SECONDS", "1,3")  # started -> stopped
DESTROY_SECONDS = _span("FAKEFLY_DESTROY_SECONDS", "0.2,0.5")
# Seconds from ``started`` until the machine's browser answers (its boot).
BROWSER_BOOT_SECONDS = _span("FAKEFLY_BROWSER_BOOT_SECONDS", "0,0")
# Seconds from ``started`` until Steel's API answers (steel_health passes).
# Never after Chromium's port: Steel launches Chromium once it listens.
STEEL_BOOT_SECONDS = float(os.environ.get("FAKEFLY_STEEL_BOOT_SECONDS", "0"))
# Seconds from Chromium's port opening until Steel accepts a WebSocket.
CDP_UPGRADE_SECONDS = float(os.environ.get("FAKEFLY_CDP_UPGRADE_SECONDS", "0"))
# Seconds a check still reads critical once its part is up: Fly evaluates
# checks on an interval, not continuously.
CHECK_LAG_SECONDS = float(os.environ.get("FAKEFLY_CHECK_LAG_SECONDS", "0"))
# How long the readiness probe takes on a hung Chromium before it gives up,
# when its script names no request timeout: the script's own timeout is used
# otherwise (``timeout:3000`` for a start and a hot claim, 3.1 seconds on
# real Fly; ``timeout:10000`` for the dead watcher's looks at assigned
# machines).
HUNG_PROBE_SECONDS = float(os.environ.get("FAKEFLY_HUNG_PROBE_SECONDS", "3"))
# Longest wait Fly accepts (its documented maximum is 60 seconds).
MAX_WAIT_SECONDS = 60

ASSUMPTIONS = [
    "A read by ID of a machine that never existed answers 404 {'error': ...}; a destroyed machine reads as state 'destroyed' and is left out of the list (Fly documents neither precisely).",
    "Delete with force=true of a started machine succeeds (200) and the machine goes destroying -> destroyed; delete of a destroyed machine answers 200 and does nothing (README: documented); without force a machine that is not stopped answers 412.",
    "Start of a started or starting machine answers 200 and changes nothing; start of a stopping machine answers 412; start of a destroyed machine answers 404 (not verified against Fly).",
    "Stop of a stopped machine answers 200 and changes nothing (not verified against Fly). The stop body's 'timeout' is a Go duration string; it is recorded, not acted on (the fake stops in FAKEFLY_STOP_SECONDS).",
    "Wait answers 200 {'ok': true} once the machine is in the state asked for, 408 when the timeout passes first; state=stopped without instance_id answers 400 (README: seen against real Fly).",
    "Update (POST /machines/{id}) with skip_launch leaves the machine stopped (stopping it first if needed) and answers the machine; without skip_launch it restarts the machine. instance_id changes on every update.",
    "Metadata writes answer 204 with no body; cordon and uncordon answer 200 {'ok': true}.",
    "A cordoned machine is not routable through the proxy even when pinned by fly-force-instance-id (README: a Fly reply, not verified). Cordon persists across stop and start until uncordon (not verified).",
    "Create answers the machine with state 'created'; without skip_launch it then boots (starting -> started). private_ip is the fake browser's IPv4 address, where Fly gives a 6PN IPv6 one.",
    "OBSERVED on real Fly (13 December 2026): a read by ID carries checks as [{'name': 'steel_health', 'status', 'output', 'updated_at'}] (updated_at RFC 3339 with fractional seconds, Fly's clock) and events as [{'type': 'start', 'status': 'started' | 'starting', 'timestamp': <milliseconds>}, ...], newest first. A stopped machine's check reads 'warning', output \"the machine hasn't started\". The fake reports the same shapes, for every machine; the list carries them too (not verified for the list).",
    "OBSERVED on real Fly (13 December 2026): a machine reads 'started' about 1 second after a start request; the steel_health check reads 'critical' while the browser boots (grace_period 30s notwithstanding) and 'passing' about 7 seconds after the start event (Fly evaluates it every 10 seconds). The fake boots the browser FAKEFLY_BROWSER_BOOT_SECONDS after 'started' and reports the check critical until then and for FAKEFLY_CHECK_LAG_SECONDS after, its updated_at being the start while critical and the instant it passed once passing.",
    "A booting browser refuses requests: Fly's proxy delivers a pinned request to the started machine but nothing answers it; the fake browser answers 502 for it.",
    "OBSERVED on real Fly (13 December 2026), probed once a second inside a booting machine on the pinned Steel image (seconds since boot: /v1/health, /v1/sessions, /v1/sessions/debug, 127.0.0.1:9222/json/version, WebSocket upgrade on :3000/): 11s: 200 200 200 ECONNREFUSED ECONNRESET; 25s: 200 200 200 200 ECONNRESET; 28s: 200 200 200 200 101. Steel's HTTP routes answer before Chromium is launched; Chromium's DevTools port opens at about 25s, on 127.0.0.1 only, and the upgrade through Steel works about 3s later. The fake keeps the order: Steel's HTTP routes after FAKEFLY_STEEL_BOOT_SECONDS, Chromium up after FAKEFLY_BROWSER_BOOT_SECONDS, WebSocket upgrades answered 502 until FAKEFLY_CDP_UPGRADE_SECONDS after that.",
    "OBSERVED on real Fly (scratch machine, pinned Steel image): a hung Chromium (SIGSTOP to every chromium process) leaves /v1/health answering 200 and steel_health passing, while the readiness probe answers exit_code 5, stdout TIMEOUT, after about 3 seconds, on every look. A crashed Chromium (SIGKILL) is relaunched by Steel at once ('[RetryManager] Browser Launch - Attempt 1/3') and the probe answers READY again within 4 seconds. The fake's /_fake/machines/{id}/chromium models both: 'hung' (exit 5 TIMEOUT after the script's own request timeout, WebSocket upgrades refused, steel_health passing) and 'crashed' (exit 4 ECONNRESET until relaunched).",
    "OBSERVED on real Fly (13 December 2026): POST /v1/apps/{app}/machines/{id}/exec with {'command': [...], 'timeout': N} answers 200 {'stdout', 'stderr', 'exit_code', 'exit_signal'} (0.12s for the readiness probe), passes the exit code through (sh -c 'exit 7' -> exit_code 7), and answers 408 {'error': 'deadline_exceeded: ...'} once the timeout passes. The readiness probe answered ERR ECONNREFUSED (Steel not up), then ERR ECONNRESET (Chromium not up), then READY 25 to 28s after boot. The fake answers the same for the probe, recognised by its command, and 408 under the 'hang' fault. NOT verified: what exec answers for a machine that is not started (the fake answers 412).",
    "Every call needs 'Authorization: Bearer <token>' (401 otherwise) and the browser app's name in the path (404 otherwise).",
]


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def new_machine_id() -> str:
    # Fly machine IDs are 14 lowercase hex characters.
    return secrets.token_hex(7)


def new_instance_id() -> str:
    return "01" + secrets.token_hex(12).upper()


def browser_ip() -> str:
    try:
        return socket.gethostbyname(BROWSER_HOST)
    except OSError:
        return ""


class Store:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        for task in getattr(self, "tasks", {}).values():
            task.cancel()
        self.machines: dict[str, dict] = {}
        self.tasks: dict[str, asyncio.Task] = {}
        self.calls: list[dict] = []
        self.seq = itertools.count(1)
        self.faults: list[dict] = []
        self.fault_ids = itertools.count(1)
        self.changed = asyncio.Event()

    def notify(self) -> None:
        self.changed.set()
        self.changed = asyncio.Event()

    # --- state ---

    def set_state(self, machine: dict, state: str) -> None:
        if machine["state"] == state:
            return
        # The browser boots from the moment the machine is started, and
        # stops with it.
        machine["_ready_at"] = time.time() + boot_seconds(machine) if state == "started" else None
        if state != machine["state"]:
            # A stop or a new boot brings a fresh Chromium.
            machine["_chromium"] = None
        if state in ("starting", "started"):
            # Fly's events, newest first, timestamps in milliseconds.
            machine["_events"].insert(
                0, {"type": "start", "status": state, "timestamp": int(time.time() * 1000)}
            )
            del machine["_events"][20:]
        machine["state"] = state
        machine["updated_at"] = now_iso()
        machine["_history"].append([time.time(), state])
        log.info(f"machine {machine['id']} -> {state}")
        self.notify()

    def transition(self, machine: dict, via: str | None, to: str, seconds: tuple[float, float]) -> None:
        """Cancel the machine's pending transition, move it to ``via`` now
        and to ``to`` after a random delay in ``seconds``."""
        old = self.tasks.pop(machine["id"], None)
        if old is not None:
            old.cancel()
        if via:
            self.set_state(machine, via)

        async def later():
            await asyncio.sleep(random.uniform(*seconds))
            self.tasks.pop(machine["id"], None)
            self.set_state(machine, to)
            if to == "started":
                machine["_booted"] += 1

        self.tasks[machine["id"]] = asyncio.get_running_loop().create_task(later())

    # --- faults ---

    def take_fault(self, endpoint: str, machine_id: str | None) -> dict | None:
        for fault in self.faults:
            if fault["endpoint"] not in (endpoint, "*"):
                continue
            if fault.get("machine_id") and fault["machine_id"] != machine_id:
                continue
            if fault["remaining"] <= 0:
                continue
            fault["remaining"] -= 1
            fault["fired"] += 1
            return fault
        return None


store = Store()


def boot_seconds(machine: dict) -> float:
    """How long this machine's browser takes to boot once started: its own
    override (``/_fake/machines/{id}/timing``, ``browser``; ``"never"``
    for a browser that never answers) or the default."""
    override = machine["_timing"].get("browser")
    if override == "never":
        return float("inf")
    low, high = override or BROWSER_BOOT_SECONDS
    return random.uniform(low, high)


def _up_since(machine: dict, at: float | None) -> bool:
    return machine["state"] == "started" and at is not None and time.time() >= at


def cdp_at(machine: dict) -> float | None:
    """When Chromium's DevTools port opens (on 127.0.0.1 only, as real
    Chromium binds it)."""
    return machine.get("_ready_at")


def steel_at(machine: dict) -> float | None:
    """When Steel's API answers (``steel_health``, every HTTP route):
    ``STEEL_BOOT_SECONDS`` after ``started``, never after Chromium's port."""
    started, cdp = last_started(machine), cdp_at(machine)
    if started is None or cdp is None:
        return None
    return min(started + STEEL_BOOT_SECONDS, cdp)


def steel_ready(machine: dict) -> bool:
    return _up_since(machine, steel_at(machine))


def chromium_mode(machine: dict) -> str | None:
    """What the control API did to the machine's Chromium while Steel stays
    up: ``hung`` (as SIGSTOP on real Fly: the probe times out, exit 5, every
    look), ``crashed`` while Steel relaunches it (exit 4 ECONNRESET until
    ``until``), or None."""
    chromium = machine.get("_chromium")
    if not chromium:
        return None
    if chromium["mode"] == "crashed" and time.time() >= chromium["until"]:
        return None  # relaunched
    return chromium["mode"]


def browser_ready(machine: dict) -> bool:
    """Whether a session can use the machine: a WebSocket upgrade through
    Steel works, ``CDP_UPGRADE_SECONDS`` after Chromium's port opened, and
    its Chromium has not been hung or crashed through the control API."""
    cdp = cdp_at(machine)
    booted = _up_since(machine, None if cdp is None else cdp + CDP_UPGRADE_SECONDS)
    return booted and chromium_mode(machine) is None


def browser_healthy(machine: dict) -> bool:
    """What the browser's own /v1/health answers: Steel up, and not made
    unhealthy through the control API."""
    return steel_ready(machine) and machine["_health"] == "passing"


def iso_ms(epoch: float) -> str:
    """An instant as Fly writes a check's ``updated_at``."""
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-4] + "Z"


def last_started(machine: dict) -> float | None:
    for event in machine["_events"]:
        if event["status"] == "started":
            return event["timestamp"] / 1000
    return None


def check_evaluated(machine: dict, up_at: float | None) -> float:
    """When a check last changed: at the start while its part boots, then
    when it passed (``up_at`` plus the lag), or when the control API changed
    the browser's health, whichever is latest."""
    started = last_started(machine) or time.time()
    when = started
    if up_at is not None and up_at != float("inf") and time.time() >= up_at + CHECK_LAG_SECONDS:
        when = max(when, up_at + CHECK_LAG_SECONDS)
    return max(when, machine.get("_health_changed") or 0.0)


def check_status(machine: dict, up_at: float | None) -> str:
    """A check on a started machine: critical until its part is up and for
    CHECK_LAG_SECONDS after, then what the control API set (passing by
    default)."""
    if up_at is None or time.time() < up_at + CHECK_LAG_SECONDS:
        return "critical"
    return machine["_health"]


def public(machine: dict) -> dict:
    """The machine as Fly's API shows it."""
    out = {k: v for k, v in machine.items() if not k.startswith("_")}
    out["config"] = json.loads(json.dumps(machine["config"]))
    # The shape captured on real Fly: name, status, output, updated_at.
    if machine["state"] == "started":
        steel = steel_at(machine)
        steel_status = check_status(machine, steel)
        out["checks"] = [
            {
                "name": "steel_health",
                "status": steel_status,
                "output": '{"status":"ok"}' if steel_status == "passing"
                else "Get \"http://172.19.0.2:3000/v1/health\": dial tcp: connect: connection refused",
                "updated_at": iso_ms(check_evaluated(machine, steel)),
            },
        ]
    else:
        out["checks"] = [
            {
                "name": "steel_health",
                "status": "warning",
                "output": "the machine hasn't started",
                "updated_at": machine["updated_at"],
            }
        ]
    out["events"] = [dict(e) for e in machine["_events"]]
    return out


def fake_view(machine: dict) -> dict:
    """The machine with the fake's own bookkeeping, for the control API."""
    out = public(machine)
    out["cordoned"] = machine["_cordoned"]
    out["history"] = machine["_history"]
    out["boots"] = machine["_booted"]
    out["vanished"] = machine["_vanished"]
    out["browser_ready"] = browser_ready(machine)
    out["chromium"] = chromium_mode(machine)
    out["ready_at"] = machine.get("_ready_at") if machine.get("_ready_at") != float("inf") else "never"
    return out


def span(machine: dict, kind: str) -> tuple[float, float]:
    """How long a ``boot`` or ``stop`` of this machine takes: its own
    override (``/_fake/machines/{id}/timing``) or the default."""
    override = machine["_timing"].get(kind)
    if override:
        return tuple(override)
    return BOOT_SECONDS if kind == "boot" else STOP_SECONDS


def err(status: int, message: str) -> web.Response:
    return web.json_response({"error": message}, status=status)


# --- Request plumbing: auth, recording, faults ---

ENDPOINTS = [
    ("POST", re.compile(r"^/v1/apps/([^/]+)/machines$"), "create"),
    ("GET", re.compile(r"^/v1/apps/([^/]+)/machines$"), "list"),
    ("GET", re.compile(r"^/v1/apps/([^/]+)/machines/([^/]+)$"), "get"),
    ("POST", re.compile(r"^/v1/apps/([^/]+)/machines/([^/]+)$"), "update"),
    ("DELETE", re.compile(r"^/v1/apps/([^/]+)/machines/([^/]+)$"), "delete"),
    ("POST", re.compile(r"^/v1/apps/([^/]+)/machines/([^/]+)/start$"), "start"),
    ("POST", re.compile(r"^/v1/apps/([^/]+)/machines/([^/]+)/stop$"), "stop"),
    ("GET", re.compile(r"^/v1/apps/([^/]+)/machines/([^/]+)/wait$"), "wait"),
    ("POST", re.compile(r"^/v1/apps/([^/]+)/machines/([^/]+)/cordon$"), "cordon"),
    ("POST", re.compile(r"^/v1/apps/([^/]+)/machines/([^/]+)/uncordon$"), "uncordon"),
    ("POST", re.compile(r"^/v1/apps/([^/]+)/machines/([^/]+)/metadata/([^/]+)$"), "metadata"),
    ("POST", re.compile(r"^/v1/apps/([^/]+)/machines/([^/]+)/exec$"), "exec"),
]


def classify(method: str, path: str):
    for m, pattern, name in ENDPOINTS:
        match = pattern.match(path)
        if m == method and match:
            return name, match.groups()
    return None, ()


@web.middleware
async def fly_api(request: web.Request, handler):
    if not request.path.startswith("/v1/"):
        return await handler(request)
    endpoint, groups = classify(request.method, request.path)
    machine_id = groups[1] if len(groups) > 1 else None
    call = {
        "seq": next(store.seq),
        "t": time.time(),
        "method": request.method,
        "path": request.path,
        "query": dict(request.query),
        "endpoint": endpoint,
        "machine_id": machine_id,
        "client": request.remote,
        "status": None,
        "fault": None,
    }
    try:
        call["body"] = await request.json() if request.can_read_body else None
    except (ValueError, UnicodeDecodeError):
        call["body"] = "<not json>"
    store.calls.append(call)

    response = await _answer(request, handler, endpoint, groups, machine_id, call)
    call["status"] = response.status
    call["t_end"] = time.time()
    return response


async def _answer(request, handler, endpoint, groups, machine_id, call):
    if request.headers.get("Authorization") != f"Bearer {TOKEN}":
        return err(401, "unauthorized")
    if endpoint is None:
        return err(404, "not found")
    if groups[0] != APP_NAME:
        return err(404, f"app {groups[0]} not found")
    fault = store.take_fault(endpoint, machine_id)
    if fault is not None:
        call["fault"] = fault["mode"]
        log.info(f"fault {fault['id']} ({fault['mode']}) on {endpoint} {machine_id or ''}")
        if fault["mode"] == "hang" and endpoint == "exec":
            # A command that runs past its timeout: Fly answers 408 once the
            # exec's own timeout has passed.
            body = call.get("body") if isinstance(call.get("body"), dict) else {}
            limit = body.get("timeout", 30)
            await asyncio.sleep(min(float(fault.get("seconds", 60)), float(limit)))
            return err(408, "deadline_exceeded: context deadline exceeded")
        if fault["mode"] == "hang":
            # Holds the call, then fails it: a hung call never takes effect.
            await asyncio.sleep(fault.get("seconds", 60))
            return err(504, "fake fly: hung call released")
        return err(fault.get("status", 500), f"fake fly: injected {fault.get('status', 500)}")
    return await handler(request)


# --- The Machines API ---

routes = web.RouteTableDef()


def find(machine_id: str) -> dict | None:
    machine = store.machines.get(machine_id)
    if machine is None or machine["_vanished"]:
        return None
    return machine


@routes.post("/v1/apps/{app}/machines")
async def create(request: web.Request) -> web.Response:
    body = await request.json()
    config = body.get("config") or {}
    machine_id = new_machine_id()
    created = now_iso()
    machine = {
        "id": machine_id,
        "name": body.get("name") or f"machine-{machine_id}",
        "state": "created",
        "region": body.get("region") or "iad",
        "instance_id": new_instance_id(),
        "private_ip": browser_ip(),
        "config": config,
        "image_ref": {"registry": "registry.fly.io", "repository": str(config.get("image", "")), "tag": "", "digest": ""},
        "created_at": created,
        "updated_at": created,
        "_history": [[time.time(), "created"]],
        "_cordoned": False,
        "_health": "passing",
        "_booted": 0,
        "_vanished": False,
        "_timing": {},
        "_ready_at": None,
        "_events": [],
        "_health_changed": None,
        "_chromium": None,
    }
    config.setdefault("metadata", {})
    store.machines[machine_id] = machine
    store.notify()
    answer = public(machine)
    if not body.get("skip_launch"):
        # The create answers "created"; the machine then boots.
        store.transition(machine, "starting", "started", span(machine, "boot"))
    return web.json_response(answer)


@routes.get("/v1/apps/{app}/machines")
async def list_machines(request: web.Request) -> web.Response:
    return web.json_response(
        [public(m) for m in store.machines.values() if not m["_vanished"] and m["state"] != "destroyed"]
    )


@routes.get("/v1/apps/{app}/machines/{id}")
async def get_machine(request: web.Request) -> web.Response:
    machine = find(request.match_info["id"])
    if machine is None:
        return err(404, "machine not found")
    return web.json_response(public(machine))


@routes.post("/v1/apps/{app}/machines/{id}")
async def update(request: web.Request) -> web.Response:
    machine = find(request.match_info["id"])
    if machine is None or machine["state"] == "destroyed":
        return err(404, "machine not found")
    body = await request.json()
    config = body.get("config")
    if not isinstance(config, dict):
        return err(400, "config is required")
    config.setdefault("metadata", machine["config"].get("metadata", {}))
    machine["config"] = config
    machine["instance_id"] = new_instance_id()
    machine["updated_at"] = now_iso()
    if body.get("skip_launch"):
        if machine["state"] not in ("stopped", "created"):
            store.transition(machine, "stopping", "stopped", span(machine, "stop"))
        else:
            store.set_state(machine, "stopped")
    else:
        store.transition(machine, "replacing", "started", span(machine, "boot"))
    return web.json_response(public(machine))


@routes.post("/v1/apps/{app}/machines/{id}/start")
async def start(request: web.Request) -> web.Response:
    machine = find(request.match_info["id"])
    if machine is None or machine["state"] in ("destroying", "destroyed"):
        return err(404, "machine not found")
    previous = machine["state"]
    if previous == "stopping":
        return err(412, "failed_precondition: machine is stopping")
    if previous in ("stopped", "created", "suspended"):
        store.transition(machine, "starting", "started", span(machine, "boot"))
    return web.json_response({"previous_state": previous, "migrated": False, "new_host": ""})


@routes.post("/v1/apps/{app}/machines/{id}/stop")
async def stop(request: web.Request) -> web.Response:
    machine = find(request.match_info["id"])
    if machine is None or machine["state"] in ("destroying", "destroyed"):
        return err(404, "machine not found")
    if machine["state"] in ("started", "starting", "replacing", "created"):
        store.transition(machine, "stopping", "stopped", span(machine, "stop"))
    return web.json_response({"ok": True})


@routes.get("/v1/apps/{app}/machines/{id}/wait")
async def wait(request: web.Request) -> web.Response:
    machine_id = request.match_info["id"]
    want = request.query.get("state", "started")
    if want == "stopped" and not request.query.get("instance_id"):
        return err(400, "instance_id is required when waiting for state stopped")
    try:
        timeout = min(int(request.query.get("timeout", "60")), MAX_WAIT_SECONDS)
    except ValueError:
        return err(400, "invalid timeout")
    deadline = time.monotonic() + timeout
    while True:
        machine = find(machine_id)
        if machine is None:
            return err(404, "machine not found")
        if machine["state"] == want:
            return web.json_response({"ok": True})
        left = deadline - time.monotonic()
        if left <= 0:
            return err(408, f"deadline_exceeded: machine is {machine['state']}, not {want}")
        changed = store.changed
        try:
            await asyncio.wait_for(changed.wait(), timeout=min(left, 1.0))
        except asyncio.TimeoutError:
            pass


async def _set_cordon(request: web.Request, cordoned: bool) -> web.Response:
    machine = find(request.match_info["id"])
    if machine is None or machine["state"] == "destroyed":
        return err(404, "machine not found")
    machine["_cordoned"] = cordoned
    return web.json_response({"ok": True})


@routes.post("/v1/apps/{app}/machines/{id}/cordon")
async def cordon(request: web.Request) -> web.Response:
    return await _set_cordon(request, True)


@routes.post("/v1/apps/{app}/machines/{id}/uncordon")
async def uncordon(request: web.Request) -> web.Response:
    return await _set_cordon(request, False)


def is_ready_probe(command: object) -> bool:
    """Whether an exec runs the control plane's readiness probe
    (``MachineService.READY_PROBE_COMMAND``): node, a WebSocket upgrade
    against Steel on 127.0.0.1:3000. Recognised by its command, never run."""
    return (
        isinstance(command, list)
        and len(command) == 3
        and command[:2] == ["node", "-e"]
        and isinstance(command[2], str)
        and 'host:"127.0.0.1",port:3000' in command[2]
        and 'Upgrade:"websocket"' in command[2]
    )


def probe_timeout_seconds(script: str) -> float:
    """The probe script's own request timeout (``timeout:NNNN`` in
    milliseconds), or ``HUNG_PROBE_SECONDS`` if it names none."""
    found = re.search(r"timeout:(\d+)", script)
    return int(found.group(1)) / 1000 if found else HUNG_PROBE_SECONDS


def exec_answer(stdout: str, exit_code: int) -> web.Response:
    return web.json_response({"stdout": stdout, "stderr": "", "exit_code": exit_code, "exit_signal": 0})


@routes.post("/v1/apps/{app}/machines/{id}/exec")
async def exec_command(request: web.Request) -> web.Response:
    """Fly's Machines exec API, with the shapes seen on real Fly: 200
    ``{stdout, stderr, exit_code, exit_signal}`` once the command ends (its
    exit code passed through), 408 ``deadline_exceeded`` past its timeout
    (the ``hang`` fault). Only the readiness probe is understood: exit 4
    ``ERR ECONNREFUSED`` before Steel listens, exit 4 ``ERR ECONNRESET``
    while Steel is up but Chromium is not (or the browser was made
    unhealthy through the control API), exit 0 ``READY`` once an upgrade
    would work. A machine that is not started answers 412."""
    machine = find(request.match_info["id"])
    if machine is None or machine["state"] == "destroyed":
        return err(404, "machine not found")
    body = await request.json()
    command = body.get("command")
    if not isinstance(command, list) or not command:
        return err(400, "command is required")
    if machine["state"] != "started":
        return err(412, f"failed_precondition: machine is {machine['state']}, not started")
    if not is_ready_probe(command):
        return web.json_response(
            {"stdout": "", "stderr": f"fake fly: {command[0]}: not understood", "exit_code": 127, "exit_signal": 0}
        )
    if not steel_ready(machine):
        return exec_answer("ERR ECONNREFUSED\n", 4)
    if chromium_mode(machine) == "hung":
        # The upgrade is accepted by nobody: the script's own request
        # timeout fires (real Fly, Chromium under SIGSTOP), unless the
        # exec's timeout comes first (408).
        hung_for = probe_timeout_seconds(command[2])
        limit = body.get("timeout", 30)
        if hung_for >= limit:
            await asyncio.sleep(limit)
            return err(408, "deadline_exceeded: context deadline exceeded")
        await asyncio.sleep(hung_for)
        return exec_answer("TIMEOUT\n", 5)
    if not browser_ready(machine) or machine["_health"] != "passing":
        return exec_answer("ERR ECONNRESET\n", 4)
    return exec_answer("READY\n", 0)


@routes.post("/v1/apps/{app}/machines/{id}/metadata/{key}")
async def metadata(request: web.Request) -> web.Response:
    machine = find(request.match_info["id"])
    if machine is None or machine["state"] == "destroyed":
        return err(404, "machine not found")
    body = await request.json()
    machine["config"].setdefault("metadata", {})[request.match_info["key"]] = str(body.get("value", ""))
    return web.Response(status=204)


@routes.delete("/v1/apps/{app}/machines/{id}")
async def delete(request: web.Request) -> web.Response:
    machine = find(request.match_info["id"])
    if machine is None:
        return err(404, "machine not found")
    if machine["state"] in ("destroying", "destroyed"):
        return web.json_response({"ok": True})
    if machine["state"] != "stopped" and request.query.get("force") != "true":
        return err(412, "failed_precondition: machine is not stopped; use force")
    store.transition(machine, "destroying", "destroyed", DESTROY_SECONDS)
    return web.json_response({"ok": True})


# --- Control API ---


@routes.get("/_fake/health")
async def health(request: web.Request) -> web.Response:
    return web.json_response({"ok": True})


@routes.get("/_fake/assumptions")
async def assumptions(request: web.Request) -> web.Response:
    return web.json_response(ASSUMPTIONS)


@routes.get("/_fake/machines")
async def fake_machines(request: web.Request) -> web.Response:
    return web.json_response([fake_view(m) for m in store.machines.values()])


@routes.get("/_fake/machines/{id}")
async def fake_machine(request: web.Request) -> web.Response:
    machine = store.machines.get(request.match_info["id"])
    if machine is None:
        return err(404, "no such machine")
    return web.json_response(fake_view(machine))


@routes.post("/_fake/machines/{id}/vanish")
async def vanish(request: web.Request) -> web.Response:
    """Delete a machine behind the control plane's back. ``?as=destroyed``
    leaves it readable as ``destroyed``; by default it answers 404."""
    machine = store.machines.get(request.match_info["id"])
    if machine is None:
        return err(404, "no such machine")
    task = store.tasks.pop(machine["id"], None)
    if task is not None:
        task.cancel()
    store.set_state(machine, "destroyed")
    if request.query.get("as") != "destroyed":
        machine["_vanished"] = True
    store.notify()
    return web.json_response(fake_view(machine))


@routes.post("/_fake/machines/{id}/state")
async def force_state(request: web.Request) -> web.Response:
    """Set a machine's state at once, behind the control plane's back."""
    machine = store.machines.get(request.match_info["id"])
    if machine is None:
        return err(404, "no such machine")
    body = await request.json()
    task = store.tasks.pop(machine["id"], None)
    if task is not None:
        task.cancel()
    store.set_state(machine, body["state"])
    return web.json_response(fake_view(machine))


@routes.post("/_fake/machines/{id}/chromium")
async def set_chromium(request: web.Request) -> web.Response:
    """Kill the machine's Chromium while Steel's API stays up
    (``steel_health`` keeps passing): ``{"mode": "hung"}`` for good, as a
    SIGSTOP; ``{"mode": "crashed", "seconds": N}`` (4 by default) until
    Steel has relaunched it, as a SIGKILL; ``{"mode": "alive"}`` restores
    it. Until a new boot, or ``alive``."""
    machine = store.machines.get(request.match_info["id"])
    if machine is None:
        return err(404, "no such machine")
    body = await request.json()
    mode = body.get("mode")
    if mode == "alive":
        machine["_chromium"] = None
    elif mode == "hung":
        machine["_chromium"] = {"mode": "hung"}
    elif mode == "crashed":
        machine["_chromium"] = {"mode": "crashed", "until": time.time() + float(body.get("seconds", 4))}
    else:
        return err(400, "mode is hung, crashed or alive")
    return web.json_response(fake_view(machine))


@routes.post("/_fake/machines/{id}/health")
async def set_health(request: web.Request) -> web.Response:
    machine = store.machines.get(request.match_info["id"])
    if machine is None:
        return err(404, "no such machine")
    machine["_health"] = (await request.json())["status"]
    machine["_health_changed"] = time.time()
    return web.json_response(fake_view(machine))


@routes.post("/_fake/machines/{id}/timing")
async def set_timing(request: web.Request) -> web.Response:
    """Override how long this machine's boots and stops take:
    ``{"boot": [low, high], "stop": [low, high], "browser": [low, high]}``
    (``browser``: from ``started`` until the browser answers, from its next
    start on; ``"never"`` for a browser that never answers); an empty list
    restores the default."""
    machine = store.machines.get(request.match_info["id"])
    if machine is None:
        return err(404, "no such machine")
    for kind, value in (await request.json()).items():
        if kind not in ("boot", "stop", "browser"):
            return err(400, "timing kinds are boot, stop and browser")
        if kind == "browser" and value == "never":
            machine["_timing"][kind] = "never"
            continue
        machine["_timing"][kind] = [float(x) for x in value] if value else None
    return web.json_response(fake_view(machine))


@routes.post("/_fake/plant")
async def plant(request: web.Request) -> web.Response:
    """Create a machine the control plane did not ask for (an orphan):
    ``{"name", "state", "age_seconds"}``; its created_at is backdated by
    ``age_seconds``."""
    body = await request.json()
    machine_id = new_machine_id()
    created = datetime.fromtimestamp(time.time() - float(body.get("age_seconds", 0)), timezone.utc)
    created_iso = created.strftime("%Y-%m-%dT%H:%M:%SZ")
    state = body.get("state", "started")
    store.machines[machine_id] = {
        "id": machine_id,
        "name": body.get("name") or f"browser-{secrets.token_hex(4)}",
        "state": state,
        "region": "iad",
        "instance_id": new_instance_id(),
        "private_ip": browser_ip(),
        "config": {"image": "registry.fly.io/fleet/steel-browser:planted", "metadata": {},
                   "guest": {"cpu_kind": "shared", "cpus": 2, "memory_mb": 2048}},
        "image_ref": {"registry": "registry.fly.io", "repository": "planted", "tag": "", "digest": ""},
        "created_at": created_iso,
        "updated_at": created_iso,
        "_history": [[time.time(), state]],
        "_cordoned": False,
        "_health": "passing",
        "_booted": 1 if state == "started" else 0,
        "_vanished": False,
        "_timing": {},
        # A planted machine has been running for a while: booted.
        "_ready_at": time.time() if state == "started" else None,
        "_events": [{"type": "start", "status": "started", "timestamp": int(created.timestamp() * 1000)}]
        if state == "started" else [],
        "_health_changed": None,
        "_chromium": None,
    }
    store.notify()
    return web.json_response(fake_view(store.machines[machine_id]))


@routes.get("/_fake/calls")
async def calls(request: web.Request) -> web.Response:
    since = int(request.query.get("since", "0"))
    return web.json_response([c for c in store.calls if c["seq"] > since])


@routes.get("/_fake/seq")
async def seq(request: web.Request) -> web.Response:
    return web.json_response({"seq": store.calls[-1]["seq"] if store.calls else 0})


@routes.post("/_fake/faults")
async def add_fault(request: web.Request) -> web.Response:
    """Fail the next ``count`` calls to ``endpoint`` (or ``*``), optionally
    only for ``machine_id``. ``mode``: ``status`` (answer ``status``, 500 by
    default) or ``hang`` (hold the call ``seconds``, 60 by default, then
    answer 504 without taking effect)."""
    body = await request.json()
    if body.get("mode", "status") not in ("status", "hang"):
        return err(400, "mode is status or hang")
    fault = {
        "id": next(store.fault_ids),
        "endpoint": body["endpoint"],
        "mode": body.get("mode", "status"),
        "status": int(body.get("status", 500)),
        "seconds": float(body.get("seconds", 60)),
        "machine_id": body.get("machine_id"),
        "remaining": int(body.get("count", 1)),
        "fired": 0,
    }
    store.faults.append(fault)
    return web.json_response(fault)


@routes.get("/_fake/faults")
async def list_faults(request: web.Request) -> web.Response:
    return web.json_response(store.faults)


@routes.delete("/_fake/faults")
async def clear_faults(request: web.Request) -> web.Response:
    store.faults.clear()
    return web.json_response({"ok": True})


@routes.post("/_fake/reset")
async def reset(request: web.Request) -> web.Response:
    store.reset()
    return web.json_response({"ok": True})


@routes.get("/_fake/flycast/{id}")
async def flycast(request: web.Request) -> web.Response:
    """Whether Fly's proxy would deliver a request pinned to this machine,
    and whether its browser would answer: ``steel_ready`` (Steel's HTTP
    routes answer), ``browser_ready`` (a WebSocket upgrade works) and
    ``healthy`` (what its /v1/health answers). The fake browser asks this
    for every pinned request."""
    machine = find(request.match_info["id"])
    if machine is None:
        return web.json_response({"routable": False, "reason": "no such machine",
                                  "browser_ready": False, "healthy": False})
    ready, healthy = browser_ready(machine), browser_healthy(machine)
    state = {"browser_ready": ready, "steel_ready": steel_ready(machine),
             "healthy": healthy, "machine_state": machine["state"]}
    if machine["state"] != "started":
        return web.json_response({"routable": False, "reason": f"machine is {machine['state']}", **state})
    if machine["_cordoned"]:
        return web.json_response({"routable": False, "reason": "machine is cordoned", **state})
    return web.json_response({"routable": True, "reason": "", **state})


def make_app() -> web.Application:
    app = web.Application(middlewares=[fly_api])
    app.add_routes(routes)
    return app


if __name__ == "__main__":
    if not TOKEN:
        raise SystemExit("FAKEFLY_TOKEN is required")
    web.run_app(make_app(), host="0.0.0.0", port=int(os.environ.get("PORT", "4280")), access_log=None)
