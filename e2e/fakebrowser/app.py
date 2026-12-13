"""Fake Steel browser for the end-to-end harness, on port 3000.

Every browser machine of the fake Fly has this service's address as its
private IP, and the proxy's FLYCAST_ADDR points here, so this one process
plays every machine. Which machine a request was meant for is the
``fly-force-instance-id`` header the proxy sets.

Before answering a pinned request it asks the fake Fly whether Fly's proxy
would deliver it (the machine is started and not cordoned) and answers 503,
as a stand-in for Fly's proxy, when it would not. It also asks whether the
machine's browser has finished booting (the fake Fly models the boot real
Fly showed: Steel answers 25 to 30 seconds after the machine is ``started``)
and answers 502, as Fly's proxy does when nothing listens behind the
machine's port, until it has.

* ``GET /v1/health``: Steel's health check. Pinned, it answers once the
  browser has booted. Not pinned but with ``X-Fleet-Machine-Id`` (the control
  plane's direct probe of a machine's private address, which bypasses Fly's
  proxy and so the cordon): 200 once that machine's browser is healthy, 503
  while it boots or is not running.
* ``POST /v1/sessions``, ``GET`` and ``DELETE /v1/sessions/{id}``: the Steel
  endpoints ``app/services/session_service.py`` defines (the control plane
  does not call them today).
* ``GET /v1/sessions/debug``: Steel's live viewer page (HTML), where a
  session's ``viewer_url`` points. ``/viewer`` answers 404, as the pinned
  Steel image does (``Route GET:/viewer not found``).
* Any other path: an HTTP echo of the machine, method, path, query, headers
  and body; or, for a WebSocket upgrade, a WebSocket that first sends a hello
  naming the machine and path, then echoes every message. An open WebSocket
  is closed as soon as the fake Fly reports its machine no longer started,
  as a machine's stop severs its connections on Fly (a cordon does not: it
  only stops new requests being routed).
* ``/_hang?seconds=N`` (pinned): answers only after N seconds (30 by
  default), a browser that does not answer.
* ``/_fake/requests`` (GET, ``?since=``) and ``/_fake/reset`` (POST): the
  harness's view of what reached the browser, for requests that are not
  pinned to a machine (the harness calls them directly).
"""

import ipaddress
import asyncio
import itertools
import json
import logging
import os
import time
import uuid

import aiohttp
from aiohttp import web

logging.basicConfig(level=logging.INFO, format="%(asctime)s fakebrowser %(message)s")
log = logging.getLogger("fakebrowser")

FAKEFLY_URL = os.environ.get("FAKEFLY_URL", "http://fakefly:4280")
PINNED = "fly-force-instance-id"
# Names the machine on the control plane's direct health probe
# (MachineService.browser_healthy).
DIRECT_MACHINE = "X-Fleet-Machine-Id"

seq = itertools.count(1)
seen: list[dict] = []
steel_sessions: dict[str, dict] = {}


def record(request: web.Request, kind: str, routed: bool, reason: str = "") -> dict:
    entry = {
        "seq": next(seq),
        "t": time.time(),
        "kind": kind,
        "machine_id": request.headers.get(PINNED),
        "method": request.method,
        "path": request.path,
        "query": request.query_string,
        "host": request.host,
        "headers": {k.lower(): v for k, v in request.headers.items()},
        "routed": routed,
        "reason": reason,
        "messages": [],
    }
    seen.append(entry)
    return entry


async def flycast(app: web.Application, machine_id: str) -> dict:
    """The fake Fly's view of the machine: ``routable``, ``reason``,
    ``browser_ready``, ``healthy``."""
    try:
        async with app["http"].get(f"{FAKEFLY_URL}/_fake/flycast/{machine_id}") as resp:
            return await resp.json()
    except Exception as e:  # the fake Fly is down: Fly's proxy would fail too
        return {"routable": False, "reason": f"fake fly unreachable: {e!r}",
                "browser_ready": False, "healthy": False}


async def routable(app: web.Application, machine_id: str) -> tuple[bool, str]:
    data = await flycast(app, machine_id)
    return bool(data["routable"]), data.get("reason", "")


def devtools_accepts_host(hostport: str) -> bool:
    """Whether Chromium's DevTools endpoint accepts this Host header: an IP
    address or localhost, with or without a port."""
    host = hostport.strip()
    if host.startswith("["):
        host = host[1:].split("]", 1)[0]
    elif host.count(":") == 1:
        host = host.rsplit(":", 1)[0]
    if host == "localhost":
        return True
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return False
    return True


async def handle(request: web.Request) -> web.StreamResponse:
    machine_id = request.headers.get(PINNED)
    is_ws = request.headers.get("Upgrade", "").lower() == "websocket"

    if machine_id is None:
        if request.path == "/_fake/requests" and request.method == "GET":
            since = int(request.query.get("since", "0"))
            return web.json_response([e for e in seen if e["seq"] > since])
        if request.path == "/_fake/reset" and request.method == "POST":
            seen.clear()
            steel_sessions.clear()
            return web.json_response({"ok": True})
        if request.path == "/_fake/health":
            return web.json_response({"ok": True})
        direct = request.headers.get(DIRECT_MACHINE)
        if direct and request.path == "/v1/health" and request.method == "GET":
            # The control plane's probe of the machine's private address.
            data = await flycast(request.app, direct)
            entry = record(request, "health_direct", bool(data.get("healthy")),
                           "" if data.get("healthy") else
                           ("browser booting" if data.get("machine_state") == "started" else "machine not running"))
            entry["machine_id"] = direct
            if not data.get("healthy"):
                return web.json_response({"error": f"browser on {direct} not answering: {entry['reason']}"},
                                         status=503)
            return web.json_response({"status": "ok"})
    else:
        data = await flycast(request.app, machine_id)
        if not data["routable"]:
            reason = data.get("reason", "")
            record(request, "ws" if is_ws else "http", False, reason)
            return web.json_response(
                {"error": f"fake fly proxy: machine {machine_id} not routable: {reason}"},
                status=503,
            )
        if not data.get("browser_ready"):
            # Delivered to the machine, but its browser is still booting:
            # nothing listens on its port yet.
            record(request, "ws" if is_ws else "http", False, "browser booting")
            return web.json_response(
                {"error": f"fake fly proxy: machine {machine_id} refused the connection (browser booting)"},
                status=502,
            )

    if request.path == "/v1/health" and request.method == "GET":
        record(request, "health", True)
        return web.json_response({"status": "ok"})

    if is_ws:
        # Steel hands the upgrade to Chromium's DevTools endpoint with the
        # Host header unchanged, and Chromium refuses any Host that is not an
        # IP address or localhost. Real Fly showed this; the fake keeps the
        # rule so a proxy that sends a hostname fails here too.
        if not devtools_accepts_host(request.headers.get("Host", "")):
            record(request, "ws", False, "host refused by devtools")
            return web.Response(
                status=500,
                text="Host header is specified and is not an IP address or localhost.",
            )
        return await websocket(request)

    if request.path == "/v1/sessions/debug" and request.method == "GET":
        record(request, "viewer", True)
        return web.Response(
            text=f"<!doctype html><title>Session debug</title><p>live viewer for {machine_id}</p>",
            content_type="text/html",
        )

    if request.path == "/viewer":
        record(request, "http", True)
        return web.json_response(
            {"message": "Route GET:/viewer not found", "error": "Not Found", "statusCode": 404},
            status=404,
        )

    if request.path.startswith("/v1/sessions"):
        return await steel(request)

    if request.path == "/_hang":
        entry = record(request, "hang", True)
        await asyncio.sleep(float(request.query.get("seconds", "30")))
        entry["answered"] = time.time()
        return web.json_response({"machine_id": machine_id, "hung": True})

    entry = record(request, "http", True)
    body = await request.text()
    return web.json_response(
        {
            "machine_id": machine_id,
            "method": request.method,
            "path": request.path,
            "query": request.query_string,
            "host": request.host,
            "headers": entry["headers"],
            "body": body,
        }
    )


async def machine_running(app: web.Application, machine_id: str) -> bool:
    try:
        async with app["http"].get(f"{FAKEFLY_URL}/_fake/machines/{machine_id}") as resp:
            return resp.status == 200 and (await resp.json())["state"] == "started"
    except Exception:
        return True  # unknown: keep the connection


async def sever_when_stopped(request: web.Request, ws: web.WebSocketResponse, entry: dict) -> None:
    machine_id = entry["machine_id"]
    while not ws.closed:
        await asyncio.sleep(0.5)
        if machine_id and not await machine_running(request.app, machine_id):
            entry["severed"] = time.time()
            log.info(f"machine {machine_id} stopped: closing its WebSocket")
            await ws.close(code=aiohttp.WSCloseCode.GOING_AWAY, message=b"machine stopped")
            return


async def websocket(request: web.Request) -> web.WebSocketResponse:
    entry = record(request, "ws", True)
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    watcher = asyncio.get_running_loop().create_task(sever_when_stopped(request, ws, entry))
    hello = {"hello": True, "machine_id": entry["machine_id"], "path": request.path}
    try:
        await ws.send_str(json.dumps(hello))
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.TEXT:
                entry["messages"].append(msg.data)
                await ws.send_str(json.dumps({"echo": msg.data, "machine_id": entry["machine_id"]}))
            elif msg.type == aiohttp.WSMsgType.BINARY:
                entry["messages"].append(f"<{len(msg.data)} bytes>")
                await ws.send_bytes(msg.data)
    finally:
        watcher.cancel()
    return ws


async def steel(request: web.Request) -> web.Response:
    record(request, "steel", True)
    parts = request.path.rstrip("/").split("/")
    if request.method == "POST" and len(parts) == 3:
        session_id = str(uuid.uuid4())
        steel_sessions[session_id] = {
            "id": session_id,
            "status": "live",
            "websocketUrl": f"ws://{request.host}/",
            "createdAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        return web.json_response(steel_sessions[session_id])
    if len(parts) == 4:
        session = steel_sessions.get(parts[3])
        if session is None:
            return web.json_response({"error": "session not found"}, status=404)
        if request.method == "GET":
            return web.json_response(session)
        if request.method == "DELETE":
            steel_sessions.pop(parts[3], None)
            return web.json_response({"success": True})
    return web.json_response({"error": "not found"}, status=404)


async def startup(app: web.Application) -> None:
    app["http"] = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3))


async def cleanup(app: web.Application) -> None:
    await app["http"].close()


def make_app() -> web.Application:
    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", handle)
    app.on_startup.append(startup)
    app.on_cleanup.append(cleanup)
    return app


if __name__ == "__main__":
    web.run_app(make_app(), host="0.0.0.0", port=int(os.environ.get("PORT", "3000")), access_log=None)
