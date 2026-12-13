# End-to-end harness

Runs the **real images** of the control plane (`backend/Dockerfile`) and the
proxy (`proxy/Dockerfile`) together, with Postgres, a fake Fly Machines API
and a fake Steel browser, in Docker Compose on one machine, and drives them
from the outside the way a client, an operator and Fly would.

```sh
make e2e                                 # build, run everything, tear down (about 40 minutes)
make e2e E2E_ARGS="-k lease"             # pytest arguments
E2E_KEEP=1 make e2e                      # leave the stack up afterwards
make e2e E2E_ARGS="$(python3 e2e/shard.py 2 4)"   # one of CI's four shards
```

**In CI** the test files are split over four shards (`e2e/shard.py`), each
on its own runner with its own stack, so the job takes about 12 minutes
instead of 42. Every `tests/test_*.py` is in exactly one shard by
construction, so a new file needs no change there; `python3 e2e/shard.py
--check 4` prints the split. The shards report as `E2E (1/4)` to `E2E
(4/4)`, and one job named `E2E` gives their combined result. A change that
touches only documentation (`*.md` files and `docs/`) skips the shards, and
`E2E` is green without them (`.github/scripts/changed-code.sh`).

`make e2e` (`e2e/run.sh`) builds the images, starts the stack and waits for
it, runs the tests in the `runner` container on the compose network, saves
every service's log to `e2e/.logs/` when anything fails, and always runs
`docker compose down -v`. Nothing is published on the host: Postgres has no
port, and the tests reach every service by its compose name. The compose
project is always `fleet-e2e`.

Needs Docker with Compose v2. No Fly account, token or network access is
used, apart from pulling base images and packages while building.

## Layout

| Path | What it is |
| --- | --- |
| `docker-compose.yml` | The stack: `postgres` (16, database `fleet_e2e_test`), `migrate` (the release command, once), `control` and `control2` (the control-plane image, one database; `control2` is in the `lease` profile), `proxy`, `fakefly`, `fakebrowser`, `runner` (profile `runner`). |
| `Dockerfile`, `requirements.in/.txt` | The harness's own image (fakes and runner); hash-locked, `make e2e-lock` re-locks. |
| `fakefly/app.py` | The fake Machines API. |
| `fakebrowser/app.py` | The fake Steel browser, on port 3000. |
| `tests/` | The scenarios, run in file order against one long-lived stack. `harness.py` (clients, `wait_until`), `dockerapi.py` (this project's containers only), `conftest.py`, `faults.py`. |
| `run.sh` | What `make e2e` runs. |

The control plane finds the fake Fly through `FLY_API_BASE_URL`, a test-only
override in `backend/app/config.py` (empty by default). The proxy's
`FLYCAST_ADDR` is the fake browser, and every fake machine's `private_ip` is
the fake browser's address, so one process plays every browser machine; the
`fly-force-instance-id` header the proxy sets says which one a request was
for. The pool is 3 machines, 1 warm.

## The fake Fly

Implements exactly the endpoints `backend/app/services/machine_service.py`
calls, with the shapes it reads: create (with `skip_launch`), get, list,
start, stop, wait, update (with `skip_launch`), metadata, cordon, uncordon,
delete, exec. State changes are asynchronous: a boot takes 0.5 to 2 seconds
(`created`/`stopped` → `starting` → `started`), a stop 1 to 3 (`stopping` →
`stopped`), a delete 0.2 to 0.5 (`destroying` → `destroyed`).

The browser boots after that in steps, as measured on real Fly on 13
December 2026 (`started` about a second after the start request; Steel's
HTTP routes, `/v1/health` included, about 7 seconds after the start;
Chromium about 25 seconds after, its DevTools port bound to 127.0.0.1 only;
a WebSocket upgrade through Steel at about 28 seconds). Here, shortened:
Steel answers `FAKEFLY_STEEL_BOOT_SECONDS` (1) after `started`, Chromium is
up `FAKEFLY_BROWSER_BOOT_SECONDS` (3 to 5) after, and upgrades work
`FAKEFLY_CDP_UPGRADE_SECONDS` (2) after that. The fake browser answers 502 to
pinned HTTP requests until Steel is up and to WebSocket upgrades until the
upgrade works, so a cold-start session handed out before that (no gate, or
a gate on `steel_health` alone) fails the cold-start WebSocket scenario.

The machine carries one check, `steel_health`, `critical` until Steel is up
and for `FAKEFLY_CHECK_LAG_SECONDS` (2) more, as Fly's check lags its
interval. Reads carry it and the events in the shape real Fly gives:
`checks` as `[{name, status, output, updated_at}]` (`warning`, "the machine
hasn't started", on a machine that is not started) and `events` with
`start` / `starting` and `started` timestamps in milliseconds, newest first.

Exec (`POST /machines/{id}/exec`) answers in the shapes seen on real Fly:
200 `{stdout, stderr, exit_code, exit_signal}`, or 408 `deadline_exceeded`
under the `hang` fault (after the request's own `timeout`). It understands
only the control plane's readiness probe, recognised by its command (`node
-e` with a WebSocket upgrade against 127.0.0.1:3000) and never run: exit 4
`ERR ECONNREFUSED` before Steel is up, exit 4 `ERR ECONNRESET` until the
upgrade works (or while the browser's health is set critical), then exit 0
`READY`. A machine that is not started answers 412 (assumed: not seen on
real Fly). Any other command exits 127.
`timing` sets one machine's Chromium boot (`{"browser": [low, high]}`, or
`"never"`: Steel answers, Chromium never does), from its next start. Every call needs
the token and the browser app's name. It also answers for Fly's proxy: the
fake browser asks it whether a request pinned to a machine would be delivered
(started and not cordoned), and closes a WebSocket once its machine stops.

Its control API, under `/_fake/`: `machines` (with history, cordon, boots),
`calls` (every API call with its caller's address, so the tests can tell
which instance made it), `faults` (the next N calls to an endpoint, or to one
machine, answer a status or hang), `machines/{id}/vanish` (deleted behind the
control plane's back: 404, or `?as=destroyed`), `machines/{id}/state`,
`machines/{id}/health`, `machines/{id}/timing`, `plant` (an orphan),
`reset`, and `assumptions`.

What it assumes about real Fly where the code's assumptions are not verified
(the full list is `ASSUMPTIONS` in `fakefly/app.py`):

- 404 for a machine that does not exist, on a read and on a delete; a
  destroyed machine reads as `destroyed` and leaves the list.
- A cordoned machine is unreachable even when pinned by
  `fly-force-instance-id`, and stays cordoned across stop and start until
  uncordoned.
- A pinned request to a stopped machine is not delivered: the fake never
  starts a machine on a request (Fly's proxy can, when a service sets
  `autostart`; the machines here set nothing).
- Reading a machine shows `stopped` after a stop; `wait` refuses
  `state=stopped` without `instance_id`.
- Start of a started machine and stop of a stopped one answer 200 and change
  nothing; start of a stopping machine answers 412.
- Metadata writes answer 204; cordon and uncordon 200.
- A machine's stop closes its connections; a cordon does not.
- `private_ip` is IPv4 (Fly gives 6PN IPv6 addresses). Nothing in the
  control plane uses it: Steel listens on IPv4 only, so on real Fly its 6PN
  address refuses the connection.
- The list carries `checks` and `events` as a read by ID does (only the read
  by ID was captured on real Fly; the watcher reads by ID before acting).
- Exec on a machine that is not started answers 412.

Observed on real Fly, no longer assumed: the browser's boot after `started`
(Steel's routes at about 7s, Chromium at about 25s, the upgrade at about
28s), the check's shape, `critical` during the boot, `warning` on a stopped
machine, and exec's answers (200 with the exit code passed through, 408 past
the timeout) (see above). Tried on real Fly and rejected as readiness
signals: a direct probe of the private address (Steel listens on IPv4 only),
`steel_health` alone (passes before Chromium launches), a TCP check of 9222
(bound to loopback), an HTTP check of `live-details` (evaluates script in
customers' pages every 10 seconds and can time out); see the main README.

## What it covers

Release command on an empty database and again (nothing to do); the
replenisher filling the pool; sessions through the proxy over HTTP and
WebSocket to the right machine; extend; authentication of every surface;
the browser's boot (nothing destroyed as unhealthy while a browser boots, a
cold-start session answering a WebSocket at once, a browser that never
answers replaced); a live session whose browser hangs ended as `lost` and
its machine destroyed, while one not-ready look or looks Fly answers 500
to end nothing (`test_66_assigned_hang.py`); release (bound, already ended, machine reuse, open WebSocket cut, the stop
retried when it fails once and until the bound when it keeps failing, with
`stop_confirmed` saying which, and an open WebSocket cut by the proxy's
re-check when the stop never takes); concurrent
requests on both instances; TTL expiry; the dead watcher (machine deleted,
destroyed, unhealthy, billing leak, orphan); Fly faults during allocation,
release, creation and destroy, and recovery of every row left in flight;
pool stop and resume; HSTS; non-root containers; the worker lease across two
instances (only the leader calls Fly, takeover after a stop and a crash); a
crash in the middle of a release and a warm-up; a database stall; an
unreachable browser. Also the release command and the server without
`DATABASE_URL`; the error format (`detail`, `code`, `request_id` and the
`X-Request-ID` header) and CORS being off by default; `GET /ready`, with the
admin's view of the lease on both instances and during a database stall; a
graceful stop (SIGINT, as Fly sends, and SIGTERM) draining a release in
flight and handing the lease over; and the proxy's limits (header read,
request body idle, upstream response headers, header size, a WebSocket
outliving them all, a client hang-up, the drain on SIGTERM).

The proxy runs with short limits here (`docker-compose.yml`): header read
2s, body idle 2s, upstream response headers 3s, keep-alive idle 5s, headers
8 KiB, session re-check every 3s.

Product findings are tests marked `xfail(strict=True)` whose reason starts
with the finding's ID: they fail today, and will turn the run red when the
behaviour changes, so the mark can be removed.

Timings are those of the product (dead watcher every 15 seconds, in-flight
deadline 150 seconds for `starting` and 90 for the other in-flight states,
readiness wait 60 seconds, boot grace 75 seconds, minimum TTL 60
seconds, lease 30 seconds). Every wait
polls with a deadline derived from them.
