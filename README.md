# Fleet — Managed Browser Pool on Fly.io

Fleet is a control plane that manages a pool of on-demand [Steel Browser](https://steel.dev) (headless Chromium) instances running as [Fly.io Machines](https://fly.io/docs/machines/). It provides instant browser sessions via API — consumers request a session, Fleet assigns a pre-warmed machine, and returns WebSocket/CDP connection URLs.

---

## Table of Contents

- [Product Vision](#product-vision)
- [Architecture Overview](#architecture-overview)
- [System Design](#system-design)
  - [Machine Lifecycle](#machine-lifecycle)
  - [Session Flow](#session-flow)
  - [Background Workers](#background-workers)
  - [Multiple Control-Plane Instances](#multiple-control-plane-instances)
  - [Pool Strategy](#pool-strategy)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [API Reference](#api-reference)
  - [Public API (API Key Auth)](#public-api-api-key-auth)
  - [Admin UI API (Admin Token Auth)](#admin-ui-api-admin-token-auth)
  - [Errors and Request IDs](#errors-and-request-ids)
  - [CORS](#cors)
- [Database Schema](#database-schema)
- [Configuration](#configuration)
- [Deployment](#deployment) ([runbook](docs/runbook.md))
- [What Has Been Built](#what-has-been-built)
- [What Is Left To Do](#what-is-left-to-do)

---

## Product Vision

Fleet solves the problem of providing instant, isolated browser environments at scale. Use cases include:

- **AI agents** that need browser access (web scraping, form filling, research)
- **Browser automation** platforms requiring isolated, pre-warmed Chrome instances
- **Testing infrastructure** needing parallel browser sessions on demand
- **Screen recording / live viewer** sessions for debugging or demos

The key value proposition: **sub-second browser session startup** by maintaining a pool of pre-created Fly Machines that can be started nearly instantly, versus 60-90 seconds for cold-provisioning a VM.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                         Consumers                               │
│              (AI Agents, Apps, Dashboards)                       │
└──────────┬───────────────────────────────────┬──────────────────┘
           │ REST API                          │ React Dashboard
           ▼                                   ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Fleet Control Plane                           │
│                  (FastAPI on Fly.io)                             │
│                                                                 │
│  ┌──────────┐  ┌──────────────┐  ┌───────────────────────────┐  │
│  │ Routers  │  │   Services   │  │    Background Workers     │  │
│  │          │  │              │  │                           │  │
│  │ sessions │  │ pool_manager │  │ replenisher    (10s loop) │  │
│  │ pool     │  │ machine_svc  │  │ ttl_enforcer    (5s loop) │  │
│  │ ui       │  │ session_svc  │  │ destroy_processor(1s loop)│  │
│  │ analytics│  │ proxy_svc    │  │ dead_watcher   (15s loop) │  │
│  └──────────┘  └──────────────┘  └───────────────────────────┘  │
│                        │                                        │
│                   PostgreSQL                                    │
└────────────────────────┼────────────────────────────────────────┘
                         │ Fly Machines REST API
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Browser Machine Pool                          │
│                  (Fly.io Machines App)                           │
│                                                                 │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐       │
│  │ Machine  │  │ Machine  │  │ Machine  │  │ Machine  │  ...   │
│  │ (hot)    │  │ (cold)   │  │ (cold)   │  │(assigned)│       │
│  │ Steel    │  │ Steel    │  │ Steel    │  │ Steel    │       │
│  │ Browser  │  │ Browser  │  │ Browser  │  │ Browser  │       │
│  └──────────┘  └──────────┘  └──────────┘  └──────────┘       │
└─────────────────────────────────────────────────────────────────┘
```

**Three Fly.io apps:**
1. **`fleet-control`** — The control plane (FastAPI + React dashboard). Always running.
2. **`fleet-browsers`** — The browser machines app. Machines are created/managed via API, not `fly deploy`.
3. **`fleet-proxy`** — Lightweight Go reverse proxy. Routes `{session_id}.{proxy_domain}` requests to the correct browser machine via Flycast, validating session status against the control plane before forwarding.

---

## System Design

### Machine Lifecycle

Machines transition through these states, tracked in PostgreSQL (the source of truth). Fly Machine metadata carries the session for information only.

```
   Fly create
       │ row registered (insert-if-absent; destroy_queue if the pool is paused)
       ▼
┌──────────────────────┐  stop, confirm stopped, set DOMAIN (skip_launch),
│    provisioning      │  confirm stopped again
│ (never claimed)      │──────────────────────────────┐
└──────────────────────┘                              ▼
                                       ┌──────────────────────┐
              ┌───────────────────────►│        cold          │◄──────────────┐
              │  Fly reports stopped   │ (confirmed stopped)  │               │
              │                        └──────────┬───────────┘               │
              │                                   │ claim, then start + wait  │
              │                                   ▼                           │
              │                        ┌──────────────────────┐               │
              │                        │      starting        │               │
              │                        └───┬──────────────┬───┘               │
              │          warm-up / admin   │              │ session cold start│
              │                            ▼              │                   │
              │                 ┌──────────────────┐      │                   │
              │                 │       hot        │      │                   │
              │                 │ (running, ready) │      │                   │
              │                 └────────┬─────────┘      │                   │
              │           session claim  │                │                   │
              │                          ▼                ▼                   │
              │                 ┌───────────────────────────────┐             │
              │                 │           assigned            │             │
              │                 │ (bound to exactly one session)│             │
              │                 └───────────────┬───────────────┘             │
              │   release (user, TTL, admin),   │      admin stop of hot ─────┤
              │   session ended first           ▼                             │
              │                 ┌───────────────────────────────┐             │
              └─────────────────│           stopping            │─────────────┘
                                │ cordon, stop (10s kill), poll │
                                └───────────────────────────────┘

  any state not on the destroy path ──(pool stop, admin destroy, watcher)──┐
                                                                           ▼
┌──────────────────────┐   ┌──────────────────────┐   ┌──────────────────┐
│    destroy_queue      │──►│     destroying        │──►│   destroyed       │
│  (queued for delete)  │   │  (Fly API in-flight)  │   │  (soft-deleted)   │
└──────────────────────┘   └──────────────────────┘   └──────────────────┘
                                     │ on failure: stays destroying; the dead
                                     └──► watcher requeues it past its deadline
```

A session's claim of a `hot` machine passes through `starting` (`hot → starting → assigned`) while Fly is asked whether the machine is really started; see [Session Flow](#session-flow).

`cold` means Fly has reported the machine `stopped`: it is written only after such a report, never when Fly merely accepts a stop, and never on an unreadable answer. That stop is also what severs every connection of the previous session. `provisioning`, `starting`, `stopping` and `destroying` are in-flight states: whoever moved a row there owns it until its deadline after `state_changed_at` (150 seconds for `starting`, which includes the browser's boot; 90 seconds for the others; see [The browser's boot](#the-browsers-boot)), and no picker claims a row in any of them. Rows written as `cold` by releases before this rule (when `cold` was written as soon as Fly accepted the stop) may still have been stopping on Fly; a cold start on such a machine fails and moves on to another one.

**State changes:** every change of state goes through one guarded function (`transition_machine` in `backend/app/db/operations.py`, plus the three pickers and `finalize_destroyed` that share its internals). A change applies only if the machine is still in one of the states the caller expects and, when the caller names one, has the expected `generation`; otherwise nothing is written and the caller backs off. Each change reads the database clock once, after the row is locked, and uses that instant for `state_changed_at`, running time and the `machine_state_transitions` row; it also increments `generation`.

**Lock order:** a transaction that locks more than one of these rows locks the `pool_config` row first, then the session, then the machine. The dead watcher, for example, locks a machine's session before it moves the machine, and changes the session only if the move applied. Pool stop locks the `pool_config` row, then ends every live session, and only then locks machines.

**Fly calls span three phases:** the intent is committed in its own short transaction (the machine moves to an in-flight state: `provisioning`, `starting`, `stopping` or `destroying`), Fly is called with no transaction open, and the outcome is committed guarded on the state and the generation the intent produced. A Fly call that fails leaves the row in its in-flight state; the dead watcher reconciles it from what Fly reports once it is past its deadline (150 seconds after `state_changed_at` for `starting`, 90 for the other in-flight states). Two steps are best effort by design and are the only exceptions: a release's cordon (a failed cordon is logged and the stop still follows, since the session has already ended and the stop severs every connection) and creation's wait for `started` (advisory; the stop is sent whatever it says). `cold` is entered only when Fly reports the machine `stopped`.

Immediately before each Fly call that changes a machine, the worker re-reads the row (one implementation, `claim_window` in `backend/app/workers/phases.py`, used by every flow) and calls Fly only if it still has the state and generation its claim produced and the claim is younger than the 90-second deadline; the re-check and the call together are bounded at 30 seconds, and the call must also end 5 seconds before the claim's deadline, so a claim is never still acting when the deadline lets someone else take the row over. What remains: a request Fly has already accepted cannot be recalled, and Fly has no fencing, so a call sent just before a takeover still takes effect (`backend/app/workers/phases.py`). Every transaction of pool stop, the dead watcher and the destroy processor bounds its lock waits (`lock_timeout`, 5 seconds); pool stop answers 503 with nothing changed when one runs out, and a worker step is skipped for that pass. Session creation, release, extension, the TTL enforcer, the replenisher and the admin machine actions follow the same three phases and bound their lock waits too; a request whose lock wait runs out answers 503 with nothing changed and can be retried. They re-check their claim before each Fly mutation, including each one of a group (cordon then stop; uncordon then the session metadata), and stop at the first that finds the claim gone. A compound phase is bounded as a whole: a cold start's start request (up to 30 seconds) and its wait (up to 30 seconds, 35 at the HTTP client) both end 5 seconds before the claim's 90-second deadline, enforced from one instant fixed at the re-check (`backend/app/workers/phases.py`, `backend/app/services/machine_flows.py`).

#### The browser's boot

Observed on real Fly (deploys of 13 December 2026, the pinned Steel image), probed once a second on localhost inside a booting machine:

| Seconds since boot | `/v1/health` | `/v1/sessions/current/live-details` | Port 9222 on 127.0.0.1 | Port 9222 on the machine's own address | WebSocket upgrade on `:3000/` |
| --- | --- | --- | --- | --- | --- |
| 10 | 200 | 500 | refused | refused | reset |
| 23 | 200 | 500 | open | refused | reset |
| 28 | 200 | 200 | open | refused | 101 |

`/v1/sessions`, `/v1/sessions/current` and `/v1/sessions/debug` answer 200 from the first row on; `/v1/sessions/current/context` and `/v1/devtools/inspector.html` behave like `live-details` (500 until about 28 seconds).

Fly reports a machine `started` about a second after the start request. Steel's API listens, and answers every route above that does not need the browser (`/v1/health` included), about 7 seconds after the start, then launches Chromium; a WebSocket upgrade through Steel, what a session's CDP client makes, works only about 25 to 28 seconds after the boot. Before any gate, machines became `hot` or `assigned` as soon as Fly said `started`, and the dead watcher, reading Fly's `steel_health` check `critical` during the boot, destroyed two of the first four machines five seconds after they became hot and ended a cold-start session as `lost` in the second it was assigned.

**The readiness signal: a one-time probe through Fly's exec API.** After Fly reports the machine started, a start polls `POST /apps/{app}/machines/{id}/exec` (`MachineService.browser_ready`) with `{"command": ["node", "-e", <script>], "timeout": 5}`. The script, run inside the machine, makes a WebSocket upgrade against Steel on `127.0.0.1:3000` and prints `READY` (exit 0) on `101`; before Steel listens it prints `ERR ECONNREFUSED`, while Steel is up but Chromium is not `ERR ECONNRESET` (both exit 4). Seen on real Fly: 200 `{"stdout": "READY\n", "stderr": "", "exit_code": 0, "exit_signal": 0}` in 0.12 seconds; exit codes pass through; a command past its timeout answers 408 `deadline_exceeded`. The probe needs no network path from the control plane, ignores the cordon, runs no script in any page, and runs while a machine starts, before a hot machine is handed out, and once a pass on each assigned machine (below). The probe has three answers: **ready** (200, an integer exit code of 0, `READY` on stdout); **not ready** (200 with one of the script's own exit codes, 3 an HTTP answer, 4 a socket error, 5 its request timing out, `PROBE_NOT_READY_EXITS`; or 408 from the exec's own timeout: the probe ran and said so); **unknown** (any other status, such as 500, 429, 401 or 412, a body in another shape, any other exit code such as 126 or 127 if `node` cannot run, an exit by signal, or a transport error: Fly did not answer the question, which says nothing about the browser; `ReadinessUnknown`). No settle follows: the probe completed the very upgrade a session's WebSocket makes.

Tried and rejected, in order:

| Signal | Why not |
| --- | --- |
| Probing Steel directly at `http://[private_ip]:3000/v1/health` | Steel listens on IPv4 only and Fly's private network (6PN) is IPv6: from the control plane the private address (and `{id}.vm.{app}.internal`) refuses the connection. Fly's proxy reaches it, but routes nothing to a cordoned machine, which a machine reused after a release is. |
| Fly's `steel_health` check alone | Passes about 7 seconds after the start, before Steel launches Chromium: a cold-start session gated on it answered in 8 seconds and its WebSocket got 502 for 30 seconds. |
| A Fly TCP check of Chromium's port 9222 | Chromium binds 9222 to 127.0.0.1 only, whatever `--remote-debugging-address` says; Fly's checker connects to the machine's own address and the check never passed. |
| A Fly HTTP check of `/v1/sessions/current/live-details` | Tracks the browser exactly (500 until the upgrade works, then 200), and worked on real Fly (warm-up 33 seconds, cold start 34.8 seconds). But Steel's handler lists every page and calls `page.title()` and `page.evaluate()` inside each of the user's pages: as a permanent check it would inject script into customers' pages every 10 seconds for the machine's life, and a page with an open `alert()` or heavy JavaScript would make it time out, read `critical`, and have the watcher destroy a healthy session past the grace. |

**Liveness stays with `steel_health`** (`MachineService.create_machine`: HTTP `GET /v1/health` on 3000, interval 10s, timeout 5s, grace period 30s), the machines' only check. It reads `critical` during the first seconds of a boot (grace period or not) and `warning` ("the machine hasn't started") on a stopped machine.

- **Health gate.** A start (the replenisher's warm-up, a session's cold start, the admin start) makes a machine `hot` or `assigned` only once the probe answers ready: about once a second (`BROWSER_HEALTH_INTERVAL_SECONDS`), each probe bounded at 8 seconds (`BROWSER_HEALTH_PROBE_SECONDS`: the exec's 5-second timeout plus the call around it), for at most **60 seconds** (`BROWSER_HEALTH_SECONDS`, about twice the 25 to 28 seconds seen), and never past the claim's deadline. No transaction is open and no pooled connection held while it waits, and a worker asks for its leadership before each probe. Not ready and unknown both mean "probe again". A machine not ready in time is a failed start (`BrowserUnhealthy`, a `FlyCallFailed`): the row stays `starting`, a session's cold start moves on to the next cold machine while its deadline has room for a whole attempt, and the replenisher's other warm-ups go on.
- **The dead watcher and a `starting` row past its deadline** that Fly reports started: `steel_health` critical past the boot grace → `destroy_queue` (`start_unhealthy`); critical inside it → left for the next pass; otherwise readiness probes decide: ready → `hot`; not ready → probed again 3 seconds later (`READY_RECHECK_PAUSE_SECONDS`), and not ready both times → `destroy_queue` (`start_not_ready`); unknown → skipped for the pass (logged as such), never destroyed on it. A row the probe cannot judge for long, `starting` past its deadline plus `PROBE_UNAVAILABLE_EXTRA_SECONDS` (150 more, 300 seconds in all), is decided on `steel_health` alone (passing → `hot`), with a warning that the probe was unavailable, so exec being down does not leave it skipped, counted as warm and billed, for ever. Otherwise no machine becomes `hot` on `steel_health` alone.
- **Warm-ups run together.** The replenisher warms up to `WARM_CONCURRENCY` (5) machines at once: it claims them one after another (each claim its own short transaction, the counts read again before each), sends their starts `RATE_LIMIT_SECONDS` apart, and lets them wait together, each through its own claim re-check and leadership check. One whose browser never comes up does not hold up the others. One that fails before its readiness wait (Fly refused or failed the start, or a database error) stops further claiming for the cycle, so a Fly outage strands one machine in `starting`, not `max_burst`. If the cycle is cancelled (shutdown) or fails, the warm-ups still running are cancelled before it returns.
- **Boot grace.** A critical `steel_health` on a `hot` or `assigned` machine counts only once Fly last started the machine **75 seconds** ago (`BOOT_GRACE_SECONDS`: the 60-second readiness budget plus one evaluation of the check, its 10-second interval and 5-second timeout), timed from Fly's latest `start`/`started` event against the database clock. An assignment changes the row, not the machine, so it gives no fresh grace. Only without such an event does the grace fall back to the row's `state_changed_at` (a null one counts as old); a listed machine with a critical check and no events is read by ID so that its events decide. A session's hot claim applies the same rule to the read it already makes: a hot machine whose check is `critical` with a last start older than the grace is not handed out; it moves `starting → destroy_queue` (`health_check_failed`), guarded on the claim, and the next hot machine is tried. What Fly reports about the machine itself (stopped, stopping, gone) is acted on at once, as before.

- **The hot path probes too.** Fly's `started` and a passing `steel_health` do not show that Chromium still runs: on real Fly a hung Chromium (SIGSTOP) left `/v1/health` answering 200 while the probe answered exit 5 `TIMEOUT` on every look (about 3 seconds each), and a crashed one (SIGKILL) was relaunched by Steel and answered `READY` again within 4 seconds. So a session's hot claim, once Fly reports the machine started and it is not skipped for a critical check, probes it before handing it out (`PoolManager._probe_hot`), with no transaction open: each look bounded at 8 seconds (`HOT_PROBE_SECONDS`, the bound every probe caller uses: above the exec's own 5-second timeout, so Fly's 408 is seen as not ready instead of being cut off as unknown). Ready → handed out. Not ready → a second look 3 seconds later (`HOT_RECHECK_PAUSE_SECONDS`, the watcher's pause); not ready twice → not handed out: `starting → destroy_queue` (`hot_not_ready`), guarded on the claim, and the next hot machine is tried (or the cold path), as for a critical check; ready on the second look → handed out. **Unknown fails open:** an answer that says nothing (`ReadinessUnknown`, a transport error, a look out of time) hands the machine out on Fly's `started`, as every hot machine was before, with a warning in the log carrying the request ID. An outage of Fly's exec API must not stop every hot allocation, and the cold path's gate would meet the same outage. A healthy hot machine costs one exec call (0.05 to 0.12 seconds on real Fly); a hung one about 3 + 3 + 3 = 9 seconds before the request moves on.
- **Assigned machines are probed too.** A Chromium that hangs mid-session (frozen, not crashed: Steel relaunches a crashed one within about 4 seconds) leaves `steel_health` passing, so the customer's CDP calls would time out until DELETE or the TTL. The dead watcher (leader only) therefore gives each `assigned` machine that Fly lists `started`, and that no repair of the same pass moved, one look per pass (`dead_watcher.probe_assigned`). **The look is the same probe, slower to give up** (`MachineService.assigned_browser_ready`): its script waits 10 seconds for the upgrade (`ASSIGNED_PROBE_REQUEST_SECONDS`) instead of 3, the exec 12 (`ASSIGNED_EXEC_TIMEOUT_SECONDS`; real Fly accepts it: `sleep 8` under a 12-second timeout answered 200 after 8.1 seconds) and the HTTP call 15 (`ASSIGNED_EXEC_HTTP_SECONDS`, also the look's own bound, `ASSIGNED_LOOK_SECONDS`). A frozen browser never answers; a slow one (node slow to start on a shared CPU throttled after heavy work, a busy Steel) eventually does, and a look that can end a session must not take one for the other. For the same reason **Fly's 408 is unknown here**: it means the script did not even finish within the exec's timeout, so the machine or Fly's exec path is slow, which says nothing about the browser (the start gate and the hot path keep their 3-second script, 5-second exec and their reading of 408 as not ready). The looks run last in the pass, after every repair has finished, so they never delay a repair of the same pass; every following pass starts later by the step's duration. At most 5 run at once (`ASSIGNED_PROBE_CONCURRENCY`), and all of a pass's looks are bounded at 30 seconds (`ASSIGNED_PROBE_STEP_SECONDS`, two rounds of looks at their bound), a look cut off by that bound being unknown; the machines least recently looked at go first, so one not reached is looked at first in the next pass. Healthy looks take about 0.1 seconds, so with a healthy pool the step costs a pass almost nothing. **Three not-ready answers in a row** for the same assignment (same machine, generation and session; `NOT_READY_LOOKS`), **the first and the latest at least 30 seconds apart** (`NOT_READY_SPAN_SECONDS`), end the session: the watcher's own repair, one transaction guarded on the machine still being `assigned` with the generation the answers were counted under, moves it `assigned → destroy_queue` (`assigned_not_ready`; destroyed, not stopped back to `cold`: the browser is bad) and ends its session as `lost` with reason **`browser_not_ready`** (only if that session is still live and bound to it), and logs a warning naming the machine, the session and how long the browser had not answered. A machine released, reassigned or taken over meanwhile is left alone, and its count goes with its assignment. Not ready means only the script's own answers (exit 3, 4, 5). A ready answer clears the count. **Unknown fails open:** an answer that says nothing (`ReadinessUnknown`: a 408, 500 or 429 from Fly; a transport error; a look out of time) neither counts nor clears. A count whose latest not-ready answer is over 120 seconds old is discarded (`NOT_READY_STALE_SECONDS`, above two passes whose looks ran to their bound, so a skipped or unknown look in between does not lose a real hang), so blips minutes apart never add up. The counts live in the leader's memory: a new leader, or one that lost the lease and regained it, starts from none (nothing in the schema). `ASSIGNED_PROBE_ENABLED=false` turns the looks off. Verified on real Fly (with the 3-second script): with a customer's CDP connection open, six looks each answered ready in about 0.1 seconds and left it undisturbed (same targets, page state and cookie, its WebSocket open), and four pages spinning `while(true){}` did not change that; with every Chromium process frozen (SIGSTOP) every look answered not ready when the script's own timeout fired (exit 5, about 3.1 seconds) while `/v1/health` answered 200 and the customer's CDP call timed out; after SIGCONT the looks answered ready again, so a stall can pass and one bad look never ends a session. A normal boot (about 28 seconds) cannot give three not-ready answers 30 seconds apart. **How long:** a look at a hung browser takes about 10 seconds (the script's timeout), so a pass with one takes about 15 + 10 = 25 seconds from start to start, and the third not-ready answer, the one that ends the session, comes about 50 seconds after the first. The first comes at most about 25 seconds after the hang (the next look begins within one ordinary pass, 15 seconds plus a few milliseconds of healthy looks, and answers 10 seconds later). **Typically, then, the session ends 60 to 75 seconds after the hang.** Worst case, every pass's looks run to their 30-second bound (many slow or hung machines): passes start 45 seconds apart plus their repairs' time, the machine's looks are one such period apart, and the session ends about 145 seconds after the hang (three periods and the last look's 10 seconds), plus the repairs' time of those passes and up to 45 seconds more for each pass in which the machine is not reached. **What the customer sees:** the session reads `lost` on `GET /sessions/{id}`; the proxy answers 410 to new connections at once and closes open ones at its next re-check (within about 30 seconds), unless the machine's destroy, which follows within seconds, has closed them first; the machine is replaced, never reused.

**The budgets.** `STARTING_DEADLINE_SECONDS` = 150: the start request (30), the wait for `started` (30, bounded at 35 by the HTTP client), the readiness wait (60), all 5 seconds (`DEADLINE_MARGIN_SECONDS`) before the deadline, with 20 to spare: 30 + 35 + 60 + 5 + 20. Only `starting` rows have the longer deadline (`phases.deadline_for`); `provisioning`, `stopping` and `destroying` keep 90 seconds. What depends on it: a `starting` row left by a failed or interrupted start (or a session's hot claim whose read failed) waits 150 seconds for the dead watcher, and counts as warming meanwhile; a start's re-check refuses to send under a `starting` claim older than 145 seconds. Session creation's cold start (`COLD_ATTEMPT_SECONDS`) is 135 seconds (lock 5 + start 30 + wait 35 + readiness 60 + lock 5) and its deadline (`CREATE_DEADLINE_SECONDS`) 213 seconds (two hot attempts of 34, the cold start, registration 10). A hot attempt (`HOT_ATTEMPT_SECONDS`, 34) is the claim's lock wait 5 + the read from Fly 5 + the readiness probe 19 (two looks of 8 and the 3-second pause, `HOT_PROBE_BUDGET_SECONDS`) + the outcome's lock wait 5; see [Session Flow](#session-flow). **In the normal case on real Fly a cold start, or a warm-up, takes about 25 to 35 seconds**; a session on a hot machine is answered at once.

**What a claim cannot do:** a request Fly has already accepted cannot be recalled. Fly offers no fencing, so a cordon, stop, start or update sent just before another actor takes the row over still takes effect; the guards only make the late actor's database write fail. The window is the gap between the re-check and Fly acting on the request.

**Allocation and pool stop:** every short transaction that adds a session or a machine row (a session's hot claim or cold-start outcome, a new machine's registration) first takes the `pool_config` row shared (`FOR SHARE`) and reads the pause flag under it; pool stop takes the row exclusively. An allocation in progress therefore makes pool stop wait, and pool stop then sees, and ends, the session it committed; an allocation that starts after pool stop has committed is refused (503 for a session; a new machine is registered straight into `destroy_queue`). In-flight work fails cleanly: pool stop bumps every machine's generation, so a cold start or a creation that was mid-flight finds its guard failing and sends nothing more.

**Hot-time tracking:** `hot_since` is set when a machine enters `hot` or `assigned` and is not already running. It is added to `total_hot_seconds` and cleared only when the machine enters `cold` or `destroyed`, so time spent in `stopping`, `destroy_queue` and `destroying`, while the machine may still be running, is counted. Entering `destroyed` also computes `cost_cents` from `total_hot_seconds`. Rows written before this rule are not backfilled: a machine already `assigned` at the upgrade whose session was cold-started by the older code has no `hot_since`, so that session accrues nothing, and running time the older rule had already closed stays closed. This enables accurate cost calculation based on actual compute usage and utilization metrics (session time vs. hot time).

**Fly API behaviour this code relies on.** Documented by Fly's Machines API (docs.fly.io/api/machines/openapi.json and the Machines resource page):

- Stop takes `timeout` as a Go duration string; releases and new machines send `"10s"`, after which Fly kills the machine.
- Update accepts `skip_launch`: the update is applied without starting the machine, which ends up `stopped`. Not allowed for spot machines. New machines get their `DOMAIN` this way, and are read once more before they become `cold`; if Fly ever reports anything but `stopped` there, the machine stays `provisioning` (a warning names the state) and the dead watcher queues it for destroy.
- Delete answers 200, 409 (another client holds a lease) or 412 (not stopped and `force` not set). Deleting a machine that is already `destroying` or `destroyed` succeeds without doing anything.

Verified against real Fly on the first deploy (13 December 2026):

- Create with `skip_launch`, then stop and `DOMAIN` update, leaves the machine `stopped`, and it becomes `cold`; start answers and the machine reads `started` about a second later; stop (the release's) answered and the machine read `stopped` within about 2 seconds (`stop_confirmed: true`); TTL expiry, pool stop and the hot path's read from Fly work.
- `started` comes long before the browser is usable: `steel_health` reads `critical` during Steel's boot and `passing` about 7 seconds after the start event, before Chromium is launched; a WebSocket upgrade through Steel works about 25 to 28 seconds after the boot; a stopped machine's check reads `warning`. A read by ID carries `checks` (`name`, `status`, `output`, `updated_at`) and `events` (`type`, `status`, `timestamp` in milliseconds). The Machines exec API answers 200 with `stdout`, `stderr`, `exit_code` (passed through) and `exit_signal`, and 408 `deadline_exceeded` past its timeout. Steel is not reachable over the private network (IPv4-only listener), and Chromium's port 9222 is bound to loopback ([The browser's boot](#the-browsers-boot)).
- The upstream `Host: localhost` lets CDP over WebSocket reach Chromium through the proxy.

Not documented, assumed, and not yet verified against real Fly:

- A 404 for a machine that does not exist, on delete and on a read by ID. The code treats a 404 to a delete as deleted and to a read as gone.
- That a machine whose browser has crashed reads as `stopped` (it has no restart policy) rather than `started`. A session's hot claim relies on it: it reads the machine once (5 seconds) and hands it out only on `started`. (That `started` does **not** mean the browser is ready is now verified, see [The browser's boot](#the-browsers-boot): a hot machine is one whose browser answered when it was warmed.)
- That reading a machine reliably shows `stopped` after a stop. Fly's wait endpoint rejects `state=stopped` (seen in the integration tests), so stops are confirmed by polling the machine.
- That a client's disconnect reaches uvicorn through Fly's edge. A client that gives up closes its connection to Fly's proxy; whether Fly's proxy then closes its connection to the control plane at once, so that `request.is_disconnected()` sees it, is not documented and not verified here (in the e2e harness clients connect directly). If it does not, the client-gone checks of session creation find the client connected, and only the deadline (`CREATE_DEADLINE_SECONDS`) bounds a request whose client has gone: a session it commits is handed to nobody, as before, until its TTL.
- Routing to a cordoned machine. A reply from the Fly team says a cordoned machine is not reachable through the Fly proxy even when pinned by `fly-force-instance-id` (as this proxy pins it). Session creation therefore treats the uncordon as required: it is retried up to three times, each attempt re-checked, and if it still fails the allocation fails with 502 (see Session Flow). Not verified against real Fly here.
- A stop sent while a newly created machine is still booting may be refused. Creation first waits (a read, up to 20 seconds) for Fly to report it started.
- Follow-up to try against real Fly: create machines with `skip_launch`, which would remove the first boot, its wait and the stop. Not used yet: the state it leaves the machine in and how its first start behaves are untested here.

### Session Flow

1. **Consumer** calls `POST /sessions` with an API key. The pool must not be paused (503 otherwise).
2. **Pool Manager** claims a `hot` machine and checks it with Fly before handing it out, in three phases: the claim (`hot → starting`) is committed; the machine is read from Fly once (`find_machine`), with no transaction open and within `HOT_CHECK_SECONDS` (5 seconds); and only if Fly reports it `started` and its browser takes a WebSocket (the readiness probe, two looks for a "not ready", unknown failing open; see [The browser's boot](#the-browsers-boot)) does one transaction move it `starting → assigned`, guarded on the claim's state and generation, and insert the session `live`, linked both ways. The database alone cannot know that a hot machine still runs: a browser that crashes stops its machine, and handing that machine out would give the client a session the proxy answers 503 for until the dead watcher ends it as `lost`. A machine Fly reports otherwise is not handed out: `stopped` moves it `starting → cold`; a 404 or `destroyed` moves it to `destroyed` with its cost, as the dead watcher finalises a machine gone from Fly; a read that fails or runs out, or any other state, leaves it `starting`, as a failed start does, for the dead watcher to reconcile past its deadline (from a fresh read: `started` → `hot`, `stopped` → `cold`). Each write is guarded on the claim and each skip is logged with the request ID. After a definite answer (`stopped`, gone) the next hot machine is tried, up to three (`HOT_CLAIM_ATTEMPTS`, the cold path's limit) and while the deadline has room for it; after any other answer (a read that fails or runs out, another state) the cold path begins at once, so a Fly API that does not answer, which tends to come in bursts, does not strand one hot machine after another in `starting` (where each also counts as warming, so the replenisher does not replace it until the dead watcher has reconciled it). A skip's write that fails (a lock wait that runs out, a database error) ends the request, as a database error anywhere in an allocation does: 503 `lock_timeout` (saying a machine may be left `starting`) or 502 `session_create_failed`. Every hot allocation costs exactly one extra Fly read, of the machine it claimed; concurrent allocations never read or assign the same machine, since a claimed machine is no longer `hot`. With no hot machine it tries up to three `cold` machines, never the same one twice: each is claimed (`cold → starting`) and committed, started and waited for with no transaction open, then moved `starting → assigned` with the session row in one transaction. A cold machine is assigned only once the readiness probe, run inside it through Fly's exec API, completes a WebSocket upgrade ([The browser's boot](#the-browsers-boot)), so the session's WebSocket answers as soon as the request returns. Only a failed Fly start or wait, a browser not ready within 60 seconds, or a claim taken over meanwhile, moves on to the next machine (that one stays `starting` until the dead watcher reconciles it, about 150 seconds); a database error aborts the request.
3. After the commit, **Proxy Service** uncordons the machine, up to three attempts, each re-checked against the assignment. A cordoned machine is not routable, even for requests pinned to it by machine ID, and a machine reused after a release is cordoned, so the uncordon is required: if it still fails, or the machine is taken over at any point of the registration (including during the metadata write, and checked once more after it), the allocation has failed and the request answers 502; the session is never handed out. The clean-up releases the session through the normal release flow (a taken-over session has already been ended by whoever took the machine), retrying a lock wait that runs out up to three times. The 502 says what happened: that the session was ended (and whether its machine is stopped, still stopping, or stopped with its final state unconfirmed), or, if the clean-up could not end it, that it could not and when it expires (also logged as an error with the session and machine IDs). The final check reads the assignment with statement and lock timeouts (2 seconds) and an application deadline, retrying once: only a read that shows another state or generation counts as a takeover; an assignment that cannot be read after a successful uncordon is handed out with a warning. The metadata write that follows, the session's ID, is best effort: a failed write, or the assignment's time window running out, skips it without failing the allocation. It is the only one: real Fly answers 429 to a second metadata write on the same machine sent straight after the first, and nothing reads the metadata, so no `pool` key is written.
4. **Response** returns `session_id`, `websocket_url`, `viewer_url`, `proxy_url` — all URLs use `{session_id}.{proxy_domain}` subdomains (machine IDs are not exposed). `viewer_url` is Steel's live viewer page, `https://{session_id}.{proxy_domain}/v1/sessions/debug` (verified on a live machine through the proxy against the pinned Steel image `ghcr.io/steel-dev/steel-browser-api@sha256:8611271220544ef5c0822dc6da1362e260349cc822a37cb63628333d6aca740e` on 13 December 2026: `/v1/sessions/debug` answers 200 `text/html`, `/v1/sessions` 200 JSON, `/v1/health` 200; `/viewer`, `/ui`, `/json/version` and `/` answer 404). In local development without a proxy domain it is `https://{browser_app}.fly.dev/v1/sessions/debug`.

**Session creation is bounded, and never leaves a session nobody received** (`backend/app/services/pool_manager.py`):

- **Deadline.** The whole request ends within `CREATE_DEADLINE_SECONDS`, 213 seconds, built from the phase budgets of an allocation that goes all the way: two hot attempts (`HOT_ATTEMPT_SECONDS`, 34 each: the claim's lock wait, 5; the read from Fly, 5; the readiness probe, 19: two looks of at most 8 seconds and the 3-second pause; the outcome's or the skip's lock wait, 5), then one cold start (`COLD_ATTEMPT_SECONDS`, 135: its claim's lock wait, 5; Fly's start request, 30; the wait for `started`, 30, bounded at 35 by the HTTP client; the readiness wait, 60; the outcome's lock wait, 5), then the uncordon and metadata write of a normal registration (10). Any attempt after the first of its kind (another hot machine, another cold start) begins only while what is left still holds its whole budget (and, for another hot machine, a cold start's after it), so, as long as each phase stays within the budget counted for it, a slow attempt never leaves a cold start to be cut off part-way, which would strand a started machine in `starting` (the budgets count lock waits, bounded at 5 seconds, and the Fly calls' bounds; a statement slow without a lock wait may take up to the 10-second statement timeout, so a database slow in that way can still push a cold start past the deadline, and the dead watcher then recovers the machine); when no room is left the answer is 503 `pool_exhausted` rather than another start. The two hot attempts and a cold start fit with registration's 10 seconds to spare. A cold machine that fails fast (its start refused, its claim taken over) is followed by the next; one that fails slowly (a start that hangs to its 30-second bound, or a browser not ready within its 60 seconds) leaves less than a whole cold start's 135 seconds, so the request then answers 503 rather than start another, and that machine stays `starting` for the dead watcher. Only a compound of slow attempts can leave registration to be cut at the deadline, and its session is then ended in the background like any other committed for nobody. In the normal case attempts take milliseconds and every one the limits allow fits. Past it the request answers **504 `session_create_timeout`** at once, and the detail says what became of the session; the work is cancelled and unwinds in the background. 504 rather than 503: the 503s are refusals answered at once with nothing changed (pool paused or exhausted, a lock wait), while this one means the server gave up waiting on what it depends on (the database, Fly), possibly part-way. A cold machine it left `starting` is reconciled by the dead watcher once past its 150-second deadline, as after any interrupted Fly call.
- **The database's side.** Every transaction a creation opens, the shared flows' and the claim re-checks' included, starts with a 10-second `statement_timeout` and a 10-second `idle_in_transaction_session_timeout` (`CREATE_STATEMENT_TIMEOUT`, `CREATE_IDLE_TIMEOUT`, set by `ops.bounded_sessions`), besides the 5-second lock timeout. The statement timeout is above the lock timeout, so a lock wait that runs out still answers 503 `lock_timeout`. A server that stops answering altogether (a stall, a partition) enforces none of these: the deadline is what bounds the request then.
- **The client disconnects.** Immediately before the commit that makes the session live, the request asks Starlette whether its client is still connected (`request.is_disconnected()`, passed down by the route). If it has gone, nothing is committed: on the hot path the machine it claimed and checked goes back `starting → hot` (guarded on the claim); on the cold path the machine it started goes the way a failed allocation's machine goes, `starting → stopping` (guarded on the claim) and the release's stop, back to `cold`. The answer is 499 `client_gone`, which nobody reads; it is for the log line. The question is asked again once the commit has returned and once the machine is routable: a session committed for a client that has gone meanwhile (for example while a stalled database held the commit) is ended at once, in the background, through the normal release flow with reason **`client_gone`**, and its machine stopped back to `cold`.
- **A commit cut off by the deadline.** Its outcome is unknown: the commit may still land once the database answers. A background task waits until no transaction holds the machine's row for a write (`FOR SHARE`; the creation's transaction wrote that row), so the commit has landed or been rolled back for good, and then ends a session it finds live through the release flow, with reason **`create_deadline`**. The same reason ends a session committed before the deadline but not yet handed out. (`create_cancelled` is used if the request is cancelled otherwise, as at shutdown, and `create_failed` for an unexpected error after the commit.) Each attempt is bounded at 15 seconds; failed ones are retried, pausing from 1 up to 10 seconds, for as long as the session's TTL, past which the TTL enforcer ends it anyway.
- Each case is logged, with the request ID like every line written for the request (background clean-ups carry it too): the disconnect and what was left, the deadline and how far the creation had got, and the clean-up's outcome.
- **Shutdown.** The lifespan's shutdown waits for these background clean-ups, alongside the workers' join and for at most `CREATION_CLEANUP_SECONDS` (15 seconds, about one attempt to end a session), before it closes the HTTP client and the database engine; any still running then is cancelled and logged. A clean-up attempt cut off by its own bound after its release's phase 1 committed (session ended, machine claimed `stopping`) is finished by its next attempt, which recognises its own reason and its own claim on the machine, and stops it; the same goes for a failed allocation's own clean-up (`allocation_failed`) cut off by the deadline. A clean-up cancelled at shutdown has no next attempt: a machine it left `stopping` waits for the dead watcher, past the 90-second deadline. The wait covers clean-ups that start while it runs (a creation the drain cut off starts its clean-up as it unwinds).
- **Limits.** The background clean-ups live in the process: one cancelled at shutdown, or lost in a crash, leaves a session committed for nobody live until its TTL (a machine it left in flight is recovered by the dead watcher). A request cut off at the deadline while a statement is in flight keeps its pooled connection until the cancelled statement unwinds (SQLAlchemy closes such a connection, which can take a couple of seconds, or until the database answers).
5. Consumer connects via WebSocket/CDP to the browser through the proxy
6. **Proxy** validates session on each new connection — resolves `session_id` → `machine_id` via the control plane's internal API on every request (live mappings are never cached, because machines are reused across sessions), and rejects requests for released/expired sessions with HTTP 410. Connections that stay open (WebSockets, streamed responses) are re-checked every 30 seconds and closed once the control plane definitely says the session is over (see [Session re-check](#session-re-check)).
7. The session ends at `expires_at` or when the consumer calls `DELETE /sessions/{id}`; or, as `lost`, when the dead watcher finds its machine gone, stopped or unhealthy, or its browser no longer answering (`browser_not_ready`, three not-ready looks at least 30 seconds apart; see [The browser's boot](#the-browsers-boot)). A `lost` session reads `lost` on `GET /sessions/{id}`, and the proxy treats it as any ended session (410).
8. The machine is cordoned, stopped, and returned to `cold` once Fly reports it stopped.

**Release is synchronous.** Phase 1 locks the session row and requires it `live` (a TTL release also requires it past `expires_at`, checked under the lock); a session that is no longer live is left alone and reported as already ended. It is set `released` with its reason, and only if its machine is `assigned` and bound to this exact session does the machine move `assigned → stopping` with its link cleared, in the same commit; a stale binding ends the session and never touches the machine. From that commit the proxy's resolve refuses the session, and the proxy closes connections still open to it at their next re-check. Phase 2 sends the cordon, then the stop with a 10-second kill timeout, each re-checked, then reads the machine until Fly reports it `stopped`. The stop is what closes every connection to the machine, so it is retried until Fly reports the machine stopped: a stop that fails (an error, or no answer within 15 seconds) is followed by a pause, 0.5 seconds doubling to at most 4, during which the machine is only read, then sent again; a stop Fly accepted but that is not confirmed within 15 seconds of reads is sent again at once. Every attempt goes through the same claim re-check as the first, so a takeover (the dead watcher, pool stop) ends the retries with nothing more sent, and so does Fly reporting the machine gone. So does a re-check that cannot be made (a database error, or the re-check running out of its own 30 seconds): a re-check that cannot be made sends nothing, and the machine stays `stopping` for the dead watcher. Phase 3 moves it `stopping → cold`, guarded on the claim's generation. Phases 2 and 3 together have one limit of 45 seconds: from the phase 1 commit for a request (`DELETE /sessions/{id}`, the admin release, an admin stop), and from when each stop starts for the stops the TTL enforcer queues. The limit covers phase 3 too, its statements and commit as well as its lock wait: a phase 3 cut off may or may not have committed, so the machine is `cold` or still `stopping` for the dead watcher, and its transaction is rolled back and closed. `DELETE /sessions/{id}` and the admin release return after phase 3, or when the 45-second limit is reached with the stop still failing or unconfirmed, in which case the machine stays `stopping` and the dead watcher finishes it. Either way the session is reported released; nothing after phase 1 turns the answer into an error, and the answer's `stop_confirmed` says whether Fly reported the machine stopped. Expect roughly 5 to 15 seconds, and never more than 45 after phase 1. The TTL enforcer's stops are the same flow, each attempt sent only while its process leads, but send at most two stops each: the enforcer runs five stops at a time and a claim may be sent under only until 85 seconds after phase 1, so a stop retried for the whole limit would keep later ones in the same cycle from sending anything; two attempts keep a slot's worst case where it was before retries, and the dead watcher finishes the rest (the sessions' open connections are closed by the proxy's re-check, which sees them expired). A failed allocation's clean-up also sends a single stop, so its 502 does not wait out the limit. A stop whose claim has become too old sends nothing and is reported as `stopping`, never as taken over. Two releases of one session at once produce one stop and one `session_released` event.

**Expiry is final at `expires_at`** (database clock). From that instant the resolve endpoint refuses the session (`session_not_active`, status `expired`) and extend refuses it, whether or not the TTL enforcer has run. Because the proxy caches that answer for 30 seconds, resolve confirms an expiry before giving it: it re-reads the session under a shared row lock (an extend holds the row exclusively, so resolve waits for it) and compares it with a fresh database clock. If that lock wait runs out (2 seconds), resolve answers 503 `session_busy`, which the proxy reports as a backend error and does not cache. A session that is clearly not expired takes no lock. Extend also refuses a session whose machine is not assigned to exactly it. Extend takes the same session row lock as release, so the enforcer, which re-checks expiry under that lock, never ends a session that was extended after its scan.

### Background Workers

| Worker | Interval | Responsibility |
|--------|----------|---------------|
| **replenisher** | 10s | Maintains pool size, one machine at a time, each step in its own short transaction. Creates machines while the total (every state but `destroying` and `destroyed`, so including `provisioning`) is below `desired_pool_size`: the pause flag is read afresh, then Fly create (a create already sent when pool stop commits is the accepted overlap), then the row is registered as `provisioning` (or `destroy_queue` if the pool is paused) under the shared `pool_config` lock with insert-if-absent; a row that already exists means the dead watcher adopted the machine as an orphan, and nothing more is done with it. Then it waits (a read, advisory) for the first boot, stops the machine with the kill timeout, confirms it stopped, sets its `DOMAIN` with `skip_launch`, reads once more that Fly reports it stopped, and moves it `provisioning → cold`. Warms machines while `hot` plus `starting`, counted again before each claim, is below `warm_pool_min`: `cold → starting`, start and wait, `starting → hot`, with the helper session cold starts use. Any Fly failure leaves the row in flight for the dead watcher. A create that fails (Fly refusing it, say with 422 or 429) is logged with Fly's status and the start of its body, ends creation for the cycle, and holds off the next create for 20 seconds, doubled after each further failure in a row up to 120 (a wait ends at the first cycle after it has passed). A create Fly accepted whose set-up did not complete counts as a failure too (its machine will be destroyed, not used), unless the pool was stopped meanwhile. A machine created and set up (or adopted) resets the wait, as does the instance not leading; a paused pool leaves it as it is, and warm-ups go on meanwhile. Respects Fly rate limits (1 mutation flow/s). |
| **ttl_enforcer** | 5s | Reads the live sessions past `expires_at` (database clock), then runs phase 1 of the release for each in its own transaction (locking the session and checking expiry again under the lock), then stops their machines (phases 2 and 3) at most five at a time, each within 45 seconds of when its stop starts. No transaction spans two sessions. |
| **destroy_processor** | 1s | Three phases: pops the machine that has waited longest in `destroy_queue` to `destroying` and commits; calls the Fly DELETE API with no transaction open (a 404 counts as deleted); then marks it `destroyed` with its cost, guarded on the generation of its pop. The delete is sent only if the row is still `destroying` with that generation. If the machine is still linked to a live session, that session ends as `lost` in the same transaction. A failed delete leaves the machine `destroying`; the dead watcher requeues it past its deadline, at the back of the queue, so one machine that cannot be deleted never holds up the others. |
| **dead_watcher** | 15s after each pass ends | First ends, as `lost` with reason `unbound`, every live session whose machine is not `assigned` to exactly that session (each session locked and checked again, a row another transaction holds skipped until the next pass; no machine touched, no Fly call): such a session can never be routed, and only the release of older code could leave one. Then snapshots every machine row (state, generation, `state_changed_at`, session link), then lists Fly machines, then repairs drift one machine at a time, each repair in its own short transaction guarded on the snapshot. The list only nominates: a repair is decided again from a fresh read of that machine by ID. Only a 404 means gone; a read that fails, takes over 10 seconds, or returns anything but that machine with a state skips the machine for the pass, so one empty, partial or garbled answer changes nothing. Reads run at most four at a time, so one slow machine does not hold up the rest. A healthy pool nominates nothing and costs no reads. Rows in `provisioning`, `stopping` or `destroying` are left alone until 90 seconds after their last change, `starting` rows until 150 seconds (the browser's boot), and such a row Fly reports started is made `hot` only if one readiness probe answers ready. A critical health check on a `hot` or `assigned` machine counts only 75 seconds after Fly last started it (the boot grace). Any repair that calls Fly first commits a claim (the move to `stopping`) and calls Fly only if the claim still holds right before the call. Orphans are adopted into the destroy queue once a fresh read by ID confirms they are live; the watcher reads them but never asks Fly to delete or stop one. Last, once every repair has finished, it gives each `assigned` machine Fly lists `started` that no repair of the pass moved one look of the readiness probe, with its slower 10-second script (at most 5 at once, 30 seconds for all of them, off with `ASSIGNED_PROBE_ENABLED`); three not-ready answers in a row for the same assignment, the first and the latest at least 30 seconds apart, queue the machine for destroy and end its session as `lost` (`browser_not_ready`); unknown answers (Fly's 408 among them) neither count nor clear. The looks never delay a repair of their own pass, but the next pass starts 15 seconds after this one ends, so the looks' time (milliseconds when healthy, about 10 seconds with a hung browser, at most 30) is added to the time between passes. See the reconcile table below and [The browser's boot](#the-browsers-boot). |

Dead watcher reconcile table. The Fly column is what a fresh read of the machine by ID says (the list only nominates candidates). "Gone" means a 404 or a reported `destroyed`; "destroyed" always computes the cost. Moving an `assigned` machine ends its bound session as `lost` (only if that session is still live and bound to it) in the same transaction. The last `assigned` row is the readiness looks, which run after every other repair of the pass, on the list's `started` (no read by ID): its rows are the ones the row above left alone.

| Database | Fly | Action |
|----------|-----|--------|
| `provisioning`, past deadline | any | `destroy_queue` |
| `starting`, past deadline (150s) | started and the readiness probe answers ready / started, probe not ready / started, `steel_health` critical 75s or more after Fly's last start / stopped / gone / other | `hot` (or, with the probe unavailable past 300s, `hot` on `steel_health`) / `destroy_queue` (`start_not_ready`, not ready on two probes) / `destroy_queue` (`start_unhealthy`) / `cold` / `destroyed` / `destroy_queue` |
| `stopping`, past deadline | stopped / gone / anything else after 10 minutes of stopping in total / started / other | `cold` / `destroyed` / `destroy_queue` / claim `stopping` again (fresh timestamp) and resend the stop / leave it |
| `destroying`, past deadline | gone / present | `destroyed` / `destroy_queue` |
| `destroy_queue` | gone | `destroyed` |
| `cold` | started / gone | claim `cold → stopping`, then stop / `destroyed` |
| `hot` | stopped / stopping / gone / `steel_health` critical 75s or more after Fly's last start | `cold` / `stopping` / `destroyed` / `destroy_queue` |
| `assigned` | stopped / stopping / gone / `steel_health` critical 75s or more after Fly's last start | `cold` / `stopping` / `destroyed` / `destroy_queue`, session `lost` |
| `assigned` | listed started, and the readiness probe not ready on three looks in a row (one a pass, same machine, generation and session), the first and the latest at least 30s apart; ready clears, unknown (Fly's 408 included) neither counts nor clears, a count idle over 120s is discarded | `destroy_queue` (`assigned_not_ready`), session `lost` (`browser_not_ready`) |
| no row | `browser-*`, created over 60s ago, not destroying or destroyed, confirmed by a read by ID | adopt: insert a `destroy_queue` row for the ID (or requeue a `destroyed` row) for the destroy processor; any other existing row means it is not an orphan. A 404 or failed read, or a missing or unreadable `created_at`, means skip. The watcher never asks Fly to change an orphan |

### Multiple Control-Plane Instances

More than one control-plane instance can run against one database. Every instance serves the whole API; only the instance holding the worker lease runs the four background workers (`backend/app/workers/leader.py`). The lease does not make the pool correct: every Fly mutation a worker makes is already claimed in the database and re-checked before it is sent, so two workers cannot both act on one machine. It stops duplicate work, such as two replenishers counting the pool and both creating machines. So the rule for doubt is simple: an instance that is not sure it leads does nothing, and the work waits for whoever does.

- **The lease** is the `worker_leases` row named `workers`. Its `holder` is the Fly machine ID (the hostname locally) plus a random suffix chosen when the process starts, so two processes on one machine are distinct. Each instance tries every 10 seconds (counted from the start of its previous attempt) to take or renew it with one statement: insert the row, or update it when it has expired or is already this holder's, and learn from the statement whether it holds it. The lease lasts 30 seconds by the database clock, and every comparison of `expires_at` uses the database clock. Under normal scheduling a healthy peer starts its next attempt within 10 seconds after the row expires, and takes the lease with it; confirming the lease can take additional time.
- **Local deadline.** An instance leads only until a local monotonic deadline: the moment its last successful attempt began, plus 30 seconds, minus a 5-second margin. A slow answer shortens leadership; it never extends it, and a confirmation that takes long uses up part of the lease. An unexpired row does not by itself make an instance leader: only a confirmed attempt does. A "not held" answer ends leadership at once, before its transaction is ended. An attempt that fails (an error, a timeout, a lock wait that runs out, a commit that does not confirm) leaves the deadline unchanged, so the instance leads until it passes and then stops, unless a later attempt succeeds first. Each attempt runs in its own transaction, bounded in the database (2-second statement and lock timeouts, and a 5-second `idle_in_transaction_session_timeout` so the server rolls the transaction back if the client disappears before committing) and at 3 seconds in the application, closing the session included: a close that overruns has its connection terminated rather than waited for.
- **Epochs.** Each time an instance goes from not leading to leading, its local epoch goes up. A worker cycle is bound to the epoch it began in, so a cycle that outlives a lapse in leadership, however short, stops at its next check even after leadership is regained: the pool it counted before the lapse may have been filled by another instance since. The epoch is local to the process, not a fencing token.
- **Back-off after an unconfirmed renewal.** A renewal whose commit may have landed without the instance learning so (the confirmation was lost, or the statement was cut off in flight) can keep the row extended while the instance's own deadline runs out, so nobody would work. Once such an instance no longer leads, it writes nothing to the row for 43 seconds after that attempt (the 30-second lease, the 3-second attempt bound and one interval), so the row expires and a healthy instance takes it. An instance still within its deadline renews as usual; a statement the database refused, or a failure before the statement was sent, wrote nothing and causes no back-off.
- **Gating.** Each worker loop checks leadership at the top of every cycle and does nothing when the instance does not lead; the cycle then carries a check bound to its epoch. Inside a cycle each worker asks again immediately before every Fly call: claimed mutations (through the one re-check, `claim_window`), and also the replenisher's create, the boot wait, the start and the wait after it, each read of a stop poll, the dead watcher's list, its reads by ID and its readiness looks at assigned machines. Workers also ask before each step that leads to Fly calls (a creation, a warm-up claim, a release, a pop from the destroy queue, a dead-watcher repair or adoption) and before each of the dead watcher's own steps (each unbound session it ends, its snapshot, each queued job before its first read). A cycle that loses leadership part-way begins nothing new, sends nothing more and leaves rows as they are; only the outcome of a Fly call already sent is still written (a created machine's row, a started machine moved to `hot`). In-flight rows are recovered by the next leader's dead watcher past their deadline. API requests (session creation, release, extend, the admin actions, pool stop) are never gated and behave the same on every instance: the shared flows take the check only from worker code.
- **Seeing the leader:** `SELECT holder, expires_at FROM worker_leases WHERE name = 'workers';` (`expires_at` is UTC, database clock). An `expires_at` in the past, or no row, means nobody leads right now. Each instance logs its holder ID at start, and logs leadership gained and lost with it.
- **Shutdown** stops admitting cycles, cancels the worker tasks, then deletes the row only if this instance still holds it, so an instance that has lost the lease cannot release another's. It runs however the application stops, including when startup fails or an error is thrown through it. The renewal task is joined first and attempts and the release run one at a time, so no attempt can write the row after the release. A healthy peer normally starts its next attempt within 10 seconds and takes the lease with it; confirming the lease can take additional time. The release is bounded; if it fails, the lease expires by itself. Disposing of the database pool afterwards is bounded too (5 seconds, then any connection still open is terminated).
- **Crash:** the workers pause until the lease expires, about 30 seconds after the last renewal, then another instance takes over at its next attempt. API requests are not affected. Machines left in flight are reconciled by the new leader's dead watcher, as after any interrupted Fly call.

**Known limit.** Leadership is checked immediately before each Fly call is handed to the HTTP client, not when its bytes leave: a request that entered the client while the lease was valid can still be transmitted after the deadline, for example while it waits for a pooled connection, and nothing recalls a request Fly has accepted. So each worker can have a few Fly calls in flight when leadership is lost, and a leader that stalls can complete the calls it had already started. The claims make that harmless for machines that have rows; an interrupted create normally leaves a `provisioning` row or an orphan, which the dead watcher destroys. What remains is one extra machine per stale leader (the replenisher creates one machine at a time, and every other worker mutation is claimed), which stays in the pool as stopped capacity if its set-up completes, since nothing scales the pool down.

### Pool Strategy

Unlike traditional cloud VMs where idle instances cost full price, Fly.io stopped machines cost nearly nothing (~$0.15/GB/month for rootfs storage). This enables an efficient two-tier pool:

- **Hot tier** — `warm_pool_min` machines kept running for instant assignment (< 100ms claim, plus one read of the machine from Fly, bounded at 5 seconds, to confirm it is started)
- **Cold tier** — Remaining machines kept stopped, ready to start in sub-seconds (~1-3s)
- **Reuse** — After a session ends, machines are stopped (not destroyed) and returned to the cold pool
- **Scale** — The replenisher only creates/destroys machines when the total pool size needs adjustment

**Cost model:** `shared-cpu-2x` (2 shared vCPUs, 2GB RAM) = ~$0.0092/hr running, ~$0.15/GB/month stopped. Costs are calculated from actual running time (`total_hot_seconds`), not machine lifetime. The analytics API provides utilization rate (session time / hot time) so you can see how efficiently the pool is being used.

---

## Tech Stack

### Backend
| Component | Technology |
|-----------|-----------|
| Framework | FastAPI 0.109+ |
| Runtime | Python 3.11, uvicorn |
| ORM | SQLAlchemy 2.0 (async) |
| Database | PostgreSQL 16 (Fly Managed Postgres) |
| Migrations | Alembic |
| HTTP Client | httpx (async) |
| Validation | Pydantic 2.5+ / pydantic-settings |
| Auth | Bearer token (API keys + admin token) |

### Frontend
| Component | Technology |
|-----------|-----------|
| Framework | React 18 |
| Language | TypeScript 5.7 |
| Build Tool | Vite 6 |
| Styling | Tailwind CSS 4 |
| Charts | Recharts 2.13 |
| Routing | React Router 7 |
| Data Fetching | Polling hooks (5s intervals) |

### Infrastructure
| Component | Technology |
|-----------|-----------|
| Platform | Fly.io (Machines API) |
| Container | Docker (python:3.11-slim) |
| Reverse Proxy | Go proxy app (`fleet-proxy`) with session validation + in-memory cache |
| TLS/Routing | Fly Proxy (built-in) |
| Database | Fly Managed Postgres |
| DNS | Fly.io `.fly.dev` domains |

**No external dependencies:** No Redis, no Caddy, no heartbeat agent, no message queue.

---

## Project Structure

```
fleet2/
├── backend/                      # FastAPI control plane
│   ├── app/
│   │   ├── main.py               # App entrypoint, lifespan, static file serving
│   │   ├── config.py             # Pydantic Settings (env vars)
│   │   ├── errors.py             # Error bodies (detail, code, request_id), request IDs, the 500 handler
│   │   ├── auth/
│   │   │   └── dependencies.py   # API key + admin token verification
│   │   ├── routers/
│   │   │   ├── sessions.py       # Public session CRUD (API key auth)
│   │   │   ├── pool.py           # Pool status endpoint (API key auth)
│   │   │   ├── ui.py             # Admin dashboard API (admin token auth)
│   │   │   ├── analytics.py      # Cost + session analytics (admin token auth)
│   │   │   ├── ready.py          # GET /ready: bounded database check (no auth; details with the admin token)
│   │   │   └── internal.py       # Internal API for proxy (session resolve, internal token auth)
│   │   ├── services/
│   │   │   ├── machine_service.py  # Fly Machines API client
│   │   │   ├── pool_manager.py     # Core: session claiming, machine lifecycle
│   │   │   ├── session_service.py  # Steel Browser session management
│   │   │   └── proxy_service.py    # Fly Proxy cordon/uncordon
│   │   ├── workers/
│   │   │   ├── replenisher.py      # Pool size maintenance (10s)
│   │   │   ├── ttl_enforcer.py     # Session expiry enforcement (5s)
│   │   │   ├── destroy_processor.py # Machine destruction queue (1s)
│   │   │   ├── dead_watcher.py     # Dead machine detection (15s)
│   │   │   ├── phases.py           # Claim re-check and bounds shared by every Fly call
│   │   │   ├── cycles.py           # In-memory time of each loop's last completed cycle (/ready)
│   │   │   └── leader.py           # Worker lease: which instance runs the workers
│   │   ├── db/
│   │   │   ├── engine.py          # SQLAlchemy async engine + session factory
│   │   │   ├── url.py             # DATABASE_URL handling shared with Alembic
│   │   │   ├── migrate.py         # Migration runner (python -m app.db.migrate)
│   │   │   ├── models.py          # ORM models (8 tables)
│   │   │   └── operations.py      # All DB queries and mutations
│   │   └── models/
│   │       └── api.py             # Pydantic request/response models
│   ├── tests/
│   │   ├── conftest.py            # Fixtures (in-memory SQLite, mocks)
│   │   ├── pg/                    # Postgres tier: fixtures, safety guard, interleaving helpers
│   │   ├── test_operations.py     # DB operation tests (24 tests)
│   │   ├── test_pool_manager.py   # Pool manager logic tests
│   │   ├── test_phased_units.py   # Three-phase flows: cold-start retry and budget, release poll, expiry, routes (46 tests)
│   │   ├── test_replenisher_flows.py # Replenisher sizing, creation and warm-up phases (20 tests)
│   │   ├── test_api.py            # API endpoint tests
│   │   ├── test_machine_service.py # Machine service tests
│   │   ├── test_dead_watcher.py   # Dead watcher reconcile table, deadline, claims, orphans (420 tests)
│   │   ├── test_destroy_processor.py # Destroy processor phases, ordering, sessions and cost (26 tests)
│   │   ├── test_pool_stop.py      # Pool stop and resume (17 tests)
│   │   ├── test_errors.py         # Error bodies hide internals; request IDs; the 500 and 422 shapes
│   │   ├── test_cors.py           # CORS off by default, exact origins only, wildcards refused
│   │   ├── test_hot_time.py       # Hot-time tracking accuracy stress tests (10 tests)
│   │   ├── test_replenisher.py    # Replenisher pause guard stress tests (6 tests)
│   │   ├── test_leader_lease.py   # Worker lease: local deadline, outcomes, holder ID, statements, shutdown order (41 tests)
│   │   ├── test_leader_gating.py  # Worker gating: NotLeader from each step, loops idle while not leading (56 tests)
│   │   ├── test_leader_fixup.py   # Epochs, back-off, bounded lease clean-up, gated sweep, shutdown on failure (64 tests)
│   │   ├── test_dispose.py        # Bounded engine dispose: abandoned, terminated, lifespan shutdown (8 tests)
│   │   ├── leader_support.py      # Fake lease clock, leadership-recording Fly mock, one-cycle loop runner
│   │   └── test_integration.py   # Real Fly.io machine deployment integration tests (4 tests)
│   ├── alembic/                   # Migrations: env.py and versions/ (0001 baseline, 0002, ...)
│   ├── alembic.ini
│   ├── Dockerfile                 # Production container (multi-stage, builds the dashboard)
│   ├── requirements.in            # Runtime dependency ranges (edit these, then make lock)
│   ├── requirements.txt           # Runtime lock with hashes: what the image installs
│   ├── requirements-test.in       # Test dependency ranges
│   └── requirements-test.txt      # Test lock with hashes (CI and local development)
├── frontend/                      # React admin dashboard
│   ├── src/
│   │   ├── main.tsx               # React entry point + router
│   │   ├── components/
│   │   │   ├── Layout.tsx         # App shell with nav + login gate
│   │   │   ├── Card.tsx           # Reusable stat card
│   │   │   └── StatusBadge.tsx    # Colored status pill
│   │   ├── pages/
│   │   │   ├── Dashboard.tsx      # Pool overview + pause/resume
│   │   │   ├── Machines.tsx       # Machine list + start/stop/destroy
│   │   │   ├── Sessions.tsx       # Session list + create/delete
│   │   │   ├── Metrics.tsx        # Boot time metrics table
│   │   │   └── Analytics.tsx      # Cost + session charts (Recharts)
│   │   ├── hooks/
│   │   │   └── usePolling.ts      # Generic polling hook (5s)
│   │   └── lib/
│   │       └── api.ts             # API client (fetch + Bearer auth)
│   ├── package.json
│   └── dist/                      # Production bundle (npm run build; gitignored)
├── proxy/                        # Go reverse proxy (session-aware)
│   ├── main.go                   # HTTP proxy: session validation, caching, Flycast routing
│   ├── Dockerfile                # Multi-stage Go build
│   ├── fly.toml                  # Fly.io deployment config (fleet-proxy)
│   └── go.mod                    # Go module (stdlib only, no external deps)
├── .github/workflows/ci.yml       # CI: backend, Postgres tier, proxy, frontend, images
├── docker-compose.yml             # Local PostgreSQL for development
├── fly.toml                       # Fly.io deployment config (fleet-control)
├── Makefile                       # Dev/test/build shortcuts
├── .dockerignore
└── README.md                      # This file
```

---

## API Reference

### Public API (API Key Auth)

All public endpoints require `Authorization: Bearer <API_KEY>` header. A key can only read, extend or release sessions it created; any other session ID returns 404.

#### Create Session
```
POST /sessions
Content-Type: application/json
Authorization: Bearer <API_KEY>

{
  "ttl": 600,          // optional, 60-3600 seconds (default: 600)
  "region": "iad"      // optional, Fly region
}

Response 200:
{
  "id": "9f2c4e1ab7d05c3e8a6f10b2d4c7e951",
  "status": "live",
  "machine_id": "d8901234abcd",
  "websocket_url": "wss://9f2c4e1ab7d05c3e8a6f10b2d4c7e951.vibesite.app/...",
  "viewer_url": "https://9f2c4e1ab7d05c3e8a6f10b2d4c7e951.vibesite.app/v1/sessions/debug",
  "proxy_url": "https://9f2c4e1ab7d05c3e8a6f10b2d4c7e951.vibesite.app",
  "ttl": 600,
  "created_at": "2026-02-22T10:00:00Z",
  "expires_at": "2026-02-22T10:10:00Z"
}

Response 503: the pool is paused (pool_paused), no machine is available (pool_exhausted),
              a lock wait ran out (lock_timeout), or session routing is not configured
              (session_routing_not_configured)
Response 502: the machine could not be made routable (allocation_failed; the detail says
              what became of the session), or creation failed unexpectedly
              (session_create_failed)
Response 504: creation did not finish within 213 seconds (session_create_timeout; the
              detail says what became of the session: none was created, or the one
              created is being ended). Retry.
```

Creation ends within 213 seconds (`CREATE_DEADLINE_SECONDS`), so set a client timeout above that, or expect to give up first. A cold start takes Chromium's boot, about 25 to 35 seconds on real Fly; the session is answered only once its WebSocket can connect. A client that gives up, or disconnects for any other reason, before the answer is never left with a live session holding a machine: see [Session Flow](#session-flow). Its request is logged as 499 `client_gone`.

#### Release Session
```
DELETE /sessions/{session_id}
Authorization: Bearer <API_KEY>

Response 200: { "status": "released", "stop_confirmed": true }
Response 200: { "status": "already_ended", "session_status": "released" }  // not live any more; nothing done
Response 404: session_not_found
Response 503: a lock wait ran out (lock_timeout); nothing was changed, retry
```

Synchronous: returns once the machine is confirmed stopped, retrying the stop when it fails or is not confirmed, and in any case within 45 seconds of the session being ended, phase 3 included. The session is ended either way. Roughly 5 to 15 seconds.

`stop_confirmed` (added after `status`; a client that reads only `status` sees no change) says what became of the machine:

| Value | Meaning |
|-------|---------|
| `true` | Fly reported the machine stopped: every connection to it is closed. That holds even if the row was then taken over by another actor before it could be marked `cold`. |
| `false` | Fly never reported the machine stopped during the release: the 45 seconds ran out with the stop still failing or unconfirmed, Fly reported the machine gone, a claim re-check could not be made, or the machine was taken over (by the dead watcher or pool stop) before a stop went out or between attempts. The machine stays `stopping` (or with whoever took it over) and the dead watcher finishes the stop. Connections still open through the proxy are closed at its next re-check, within `PROXY_SESSION_RECHECK_INTERVAL` (30 seconds by default). |
| `null` | The session's machine was no longer bound to it (it had already moved on), so this release sent no stop. |

The admin release (`DELETE /api/ui/sessions/{id}`) answers the same way.

#### Extend Session TTL
```
PATCH /sessions/{session_id}/extend
Authorization: Bearer <API_KEY>

{ "extend_by": 300 }   // seconds, 60-3600

Response 200:
{
  "id": "sess_...",
  "new_expires_at": "2026-02-22T10:15:00Z",
  "ttl": 900
}

Response 400: the session is not live (session_not_live), is past its expires_at
              (session_expired; expiry is final), has no expiry (session_no_expiry), is not
              attached to a machine (session_not_attached), or the total TTL would exceed the
              maximum (ttl_limit_exceeded)
Response 503: a lock wait ran out (lock_timeout); nothing was changed, retry
```

#### Get Session Details
```
GET /sessions/{session_id}
Authorization: Bearer <API_KEY>

Response 200: SessionResponse object
```

#### Pool Status
```
GET /pool/status
Authorization: Bearer <API_KEY>

Response 200:
{
  "total": 20,
  "cold": 12,
  "starting": 0,
  "hot": 5,
  "assigned": 3,
  "stopping": 0,
  "destroy_queue": 0,
  "destroying": 0,
  "provisioning": 0,
  "paused": false
}
```

### Admin UI API (Admin Token Auth)

All admin endpoints require `Authorization: Bearer <ADMIN_TOKEN>`. The token is checked by one constant-time comparison (`is_admin` in `app/auth/dependencies.py`), which `/ready` uses too.

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/ui/dashboard` | Pool status + session counts + avg boot time |
| GET | `/api/ui/machines` | List all machines (filter: `?pool=hot`) |
| GET | `/api/ui/machines/{id}` | Machine detail |
| POST | `/api/ui/machines/{id}/stop` | Stop a `hot` or `assigned` machine (409 for any other state, before any Fly call). An assigned machine's live session is ended as by a release; then cordon, stop, poll, `cold`, the stop retried as for a release. Returns `{"status": "stopped"}` once Fly reports it stopped, `{"status": "stopping"}` when the 45-second limit is reached with the stop still failing or unconfirmed, or Fly reports the machine gone (the dead watcher finishes it), `{"status": "unconfirmed"}` when Fly reported the machine stopped but the final write (`stopping → cold`) was cut off or failed, so the row is `cold` or still `stopping`, or `{"status": "taken_over"}` when another actor moved the machine, before a stop was sent or after Fly reported it stopped |
| POST | `/api/ui/machines/{id}/start` | Start a `cold` machine and make it `hot`, with the warm-up helper, answering once its browser takes a WebSocket (the exec readiness probe; up to 60 seconds after Fly reports it started) (409 for any other state; 503 while the pool is paused; 502 if the start fails, leaving it `starting` for the dead watcher) |
| DELETE | `/api/ui/machines/{id}` | Queue a machine for destruction (409 if it is already on the destroy path). An assigned machine's live session is ended and the machine moved to `destroy_queue` with its link cleared, in one transaction; never through `cold` |
| GET | `/api/ui/sessions` | List sessions (filter: `?status=live`) |
| POST | `/api/ui/sessions/create` | Admin-create a session |
| DELETE | `/api/ui/sessions/{id}` | Admin-release a session, synchronously, like `DELETE /sessions/{id}` |
| GET | `/api/ui/metrics` | Boot time metrics |
| GET | `/api/ui/events` | Pool event log |
| POST | `/api/ui/pool/stop` | Pause the pool, end every live session (`released`, reason `pool_stopped`) and queue every machine not already on the destroy path for the destroy processor, in one transaction committed before the response. Makes no Fly calls. Answers 503 with nothing changed if a lock wait runs out; machines keep running, and billing, until the processor reaches them (about one per second). Returns `{"status": "paused", "sessions_ended": n, "machines_queued": m}` |
| POST | `/api/ui/pool/start` | Resume the pool (committed before the response). Waits for allocations holding the `pool_config` row; answers 503 with nothing changed if that lock wait runs out |
| GET | `/api/ui/analytics/costs` | Cost analytics: total cost, hot seconds, utilization %, cost/session (`?days=30`) |
| GET | `/api/ui/analytics/sessions` | Session analytics (`?days=30`) |
| GET | `/health` | Health check (no auth): see [Health and readiness](#health-and-readiness) |
| GET | `/ready` | Readiness: database check (no auth); more with the admin token. See [Health and readiness](#health-and-readiness) |

### Health and readiness

Two unauthenticated probes, for different questions:

| | `GET /health` | `GET /ready` |
|---|---|---|
| Answers | Is the process up? | Can this instance use the database now? |
| Touches the database | Never | `SELECT 1`, bounded |
| Body | `{"status": "ok", "version": "1.0.0"}`, always 200 | 200 `{"status": "ready"}`, or 503 `{"status": "not_ready", "reason": "database", "detail": "The database is not ready", "code": "not_ready", "request_id": "..."}` |
| Use it for | Fly's routing check (`fly.toml`), and anything that decides whether to restart or stop routing to an instance | Deploy scripts, monitors and alerting, and an operator checking an instance; with the admin token, why workers do or do not run here |

Fly routes on `/health` only. Do not point `fly.toml` checks at `/ready`: a database outage fails `/ready` on every instance at once, and Fly would take them all out of routing, although requests that do not need the database (the dashboard, `/health`) still work and every instance recovers by itself when the database does.

`/ready` is bounded twice, so it answers within about two seconds whatever the database or the network does. In the database, its transaction sets a 1-second statement and lock timeout and a 5-second idle-in-transaction timeout (the helpers in `app/db/operations.py`); in the application, a 2-second deadline covers everything, checking a connection out and connecting included. At the deadline it answers 503 at once; the query is cancelled and its session closed in the background. It uses the app's own connection pool, so an exhausted pool shows as not ready too. The error is logged as a warning (`Readiness check failed`, once per check), never returned.

The 503 is in the [error format](#errors-and-request-ids) every error response has, with the probe's own fields kept: `status` and `reason`, plus `detail`, `code: "not_ready"` and `request_id` (the same as the `X-Request-ID` header). A 200 carries none of the error fields.

**One check at a time, reused for a second.** `/ready` is the only route that uses the database without credentials, so a flood of probes must not fill the connection pool the API needs (30 connections; an API request waits up to 30 seconds for one). At most one check runs at a time per instance: a probe that arrives while one is in flight waits for it and gets its result, and a finished check's result is answered to every probe for 1 second. Whatever the request rate, an instance runs at most about one check a second, on one connection at a time. A probe that disconnects does not cancel the check others are waiting on. A check is `SELECT 1` and then, within what is left of its 2 seconds, the lease row, so the admin's details come from the same check and add no query; only `SELECT 1` decides the status. A probe can therefore see a result up to a second old, plus the check's own duration.

With the admin token (`Authorization: Bearer <ADMIN_TOKEN>`, exactly as the admin routes) the body adds, whether ready or not:

```json
{
  "status": "ready",
  "lease": {"holder": "e784079b-3f1a9c0d2b4e6f70", "expires_at": "2026-12-04T11:30:29.801791Z", "holder_is_this_instance": true},
  "leading": true,
  "seconds_since_last_cycle": {"ttl_enforcer": 1.204, "replenisher": 6.881, "destroy_processor": 0.318, "dead_watcher": null}
}
```

- `lease` — the `workers` row as the shared check read it (so up to a second old): its holder, `expires_at` by the database clock in UTC, and whether the row names this instance. `holder` and `expires_at` are null when there is no row; `lease` is null when it could not be read (database not ready, or the read ran out of what was left of the same 2 seconds).
- `leading` — whether this instance leads now, read at each request from its local state (the lease's local deadline). It can disagree with the row: a row naming this instance whose renewal was not confirmed in time is `holder_is_this_instance: true` with `leading: false`.
- `seconds_since_last_cycle` — per worker loop, seconds since its last completed cycle in this process, or null if none has completed here (a process that has never led shows nulls). Only a cycle that ran and returned counts: one ended by an exception that reaches the loop (`NotLeader` from a gate, or an unexpected error) does not, while failures a cycle handles itself (one machine that could not be created) do not stop it counting. On the leader, a growing value therefore means a loop that is stuck or whose cycles keep failing outright. Kept in memory (`app/workers/cycles.py`), lost at restart.

Without the token, or with a wrong one, `/ready` answers the basic body with the same status: never 401, since it is a probe.

### Internal API (Internal Token Auth)

| Method | Path | Description |
|--------|------|-------------|
| GET | `/internal/resolve/{session_id}` | Resolve session to machine_id (used by Go proxy) |

All internal endpoints require `Authorization: Bearer <INTERNAL_API_TOKEN>`. They are served by the same public app as the rest of the API, so the network is not treated as a trust boundary; with no token configured they return 503.

The resolve endpoint returns `{"machine_id": "...", "status": "live"}` only while the session is live **and** its machine is still assigned to that session. Otherwise it returns 404 with an error code: `session_not_found`, `session_not_active` (final) or `session_machine_unbound`; or 503 `session_busy` when it could not confirm an expiry in time (not final, not cached by the proxy). A live session past its `expires_at` is `session_not_active` with status `expired`: expiry is final at that instant, before the TTL enforcer releases it.

The proxy also accepts `{machine_id}.{proxy_domain}` for control-plane-to-machine calls, but only when the request carries the same token in an `X-Fleet-Internal-Token` header. The header is stripped before the request reaches the machine.

### Errors and Request IDs

Every error response, from every endpoint, has the same JSON body (`backend/app/errors.py`):

```json
{
  "detail": "No machines available (hot=0, cold exhausted)",
  "code": "pool_exhausted",
  "request_id": "0f6c1b2e-8a44-4d19-9c3e-5b7a0d21f8ac"
}
```

- `detail` is the human message, in the key clients already read. It says what happened (for a failed allocation, what became of the session; for a lock wait, that nothing was changed), never why internally: no exception text, Fly API body, internal URL or private address is sent. The internal API keeps its `{"error": ...}` object here, which the proxy reads.
- `code` is stable and machine-readable: branch on it rather than on `detail`.
- `request_id` is the request's ID, also sent as the `X-Request-ID` header.

Request validation errors (422) keep FastAPI's `detail` list (`loc`, `msg`, `type`, ...) and add `code: "validation_error"` and `request_id`. An exception no handler expected answers 500 `internal_error` with the detail `"Internal server error"`, never a traceback or the exception's text.

**Request IDs.** Send `X-Request-ID` to choose a request's ID. It is used as it is if it is 1 to 64 characters of `A-Z`, `a-z`, `0-9` and `-`, and replaced by a new UUID otherwise: an ID ends up in a header and in log lines, so nothing else is taken. Every response, success or error, carries the ID in `X-Request-ID`. Every log line written while the request is served carries it too (`[<request id>]` after the logger name; `-` outside a request), and each error response writes one line with the method, path, status and code, plus the full exception chain when an exception caused it, whether raised `from` it or while it was being handled (with the traceback for a 500 or a 502). To debug a client's error, search the logs for its `request_id`.

| Code | Status | Meaning |
|------|--------|---------|
| `missing_credentials` | 401 | No `Authorization: Bearer` header |
| `invalid_api_key`, `invalid_admin_token`, `invalid_internal_token` | 403 | The token is not valid for this API |
| `session_not_found` | 404 | No such session, or not this key's |
| `machine_not_found` | 404 | No such machine (admin) |
| `not_found`, `method_not_allowed` | 404, 405 | No such route, or not with this method |
| `session_not_live`, `session_expired`, `session_no_expiry`, `session_not_attached`, `ttl_limit_exceeded` | 400 | Extend refused; nothing was changed |
| `wrong_state` | 409 | An admin machine action does not accept the machine's state |
| `validation_error` | 422 | The request body, path or query is malformed |
| `internal_error` | 500 | Unexpected failure; the logs have it under the request ID |
| `service_not_ready` | 500 | The service has not finished starting (admin) |
| `allocation_failed` | 502 | A machine was assigned but could not be made routable; the detail says whether the session was ended |
| `session_create_failed` | 502 | Session creation failed unexpectedly |
| `session_create_timeout` | 504 | Session creation did not finish within 213 seconds; the detail says what became of the session. Retry |
| `client_gone` | 499 | Session creation: the client disconnected before its session was handed out. Never read by a client; it marks the request's log line |
| `machine_start_failed` | 502 | An admin start's Fly call failed; the machine stays `starting` for the dead watcher |
| `pool_paused` | 503 | The pool is paused |
| `pool_exhausted` | 503 | No hot machine was free and no cold machine could be started |
| `lock_timeout` | 503 | A database lock wait ran out; the detail says what, if anything, was changed. Retry |
| `session_routing_not_configured` | 503 | Running on Fly without `BROWSER_PROXY_DOMAIN` |
| `not_ready` | 503 | `GET /ready`: the database check failed or ran out of time (the body also has `status` and `reason`) |
| `internal_token_not_configured` | 503 | `INTERNAL_API_TOKEN` is not set (internal API) |
| `session_not_found`, `session_not_active`, `session_machine_unbound`, `session_busy` | 404, 503 | Internal API: the same as `detail.error` (see above) |

**Changes from earlier versions.** Clients that read only `detail` and the status keep working, except for these:

- An unexpected `RuntimeError` during session creation (`POST /sessions`, `POST /api/ui/sessions/create`) answers **502** `session_create_failed` with the detail `Failed to create session`. It used to answer 503 with the exception's text, only because the expected 503 refusals (pool paused, no machine, lock wait, routing not configured) are `RuntimeError`s too.
- An unexpected `ValueError` during extend (`PATCH /sessions/{id}/extend`) answers **500** `internal_error`. It used to answer 400 with the exception's text; only extend's own refusals (the `session_*` and `ttl_limit_exceeded` codes) are 400s now.
- A failed allocation's detail no longer names the exception type: `Failed to create session: [AllocationFailed] Machine … could not be made routable; …` is now `Failed to create session: Machine … could not be made routable; …`. The text after it, which says what became of the session, is unchanged.
- When cold starts failed, the `pool_exhausted` detail no longer ends with the last failure: `No machines available (hot=0, cold exhausted: Failed to start cold machine …: <Fly error>)` is now `No machines available (hot=0, cold exhausted)`. The failures are logged, under the request ID.
- An admin start that fails answers `Failed to start machine <id>; it stays starting until the dead watcher reconciles it`, without the Fly error that used to follow the machine ID.
- Every other unexpected failure, and any unexpected creation error that is not a `RuntimeError`, no longer carries its text or type name.
- Session creation used to have no server-side bound: it now answers **504** `session_create_timeout` after 213 seconds (115 before the browser's readiness wait was added, 175 before the hot claim's probe), and a client that disconnects before its answer gets no session (one committed meanwhile is released with reason `client_gone`).

### CORS

Cross-origin browser calls are refused by default: the app installs no CORS middleware, so a browser lets no other origin's page read a response. Nothing needs them: the dashboard is served from the same origin as the API, the Vite dev server proxies `/api`, `/sessions`, `/pool` and `/health` to the backend (`frontend/vite.config.ts`), and the public API is called from servers.

To let a browser app on another origin call the API, set `CORS_ALLOWED_ORIGINS` to a comma-separated list of exact origins (`scheme://host[:port]`, no path or trailing slash), for example `https://app.example.com,http://localhost:3000`. Only those origins are allowed, with the methods `GET`, `POST`, `PATCH` and `DELETE`, the request headers `Authorization`, `Content-Type` and `X-Request-ID`, and `X-Request-ID` exposed to the page. Credentials (cookies, HTTP authentication) are never allowed: the page sends the bearer token itself. The process refuses to start if the list contains `*` (alone or in a pattern such as `https://*.example.com`) or `null`, since each would let pages nobody named call the API, or anything that is not an exact origin. Each origin must also be written the way browsers send it in the `Origin` header, because origins are compared as exact strings: lowercase scheme and host, no trailing dot, no userinfo, path, query or fragment, an IPv6 address compressed (`http://[::1]:5173`), a non-ASCII host in its `xn--` form, and no port when it is the scheme's default (`https://app.example.com`, not `https://app.example.com:443`). Anything else would be accepted and never match, so it is refused at startup with the form to write instead.

---

## Database Schema

8 tables, defined by the SQLAlchemy models and created by the Alembic migrations (see [Migrations](#migrations)). The app does not create tables at startup.

### `machines`
| Column | Type | Description |
|--------|------|-------------|
| id | String(50) PK | Fly Machine ID |
| pool | String(20) | State: `provisioning`, `cold`, `starting`, `hot`, `assigned`, `stopping`, `destroy_queue`, `destroying`, `destroyed` |
| fly_app | String(100) | Fly app name |
| region | String(10) | Fly region (e.g., `iad`) |
| size | String(50) | Machine preset (e.g., `shared-cpu-2x`) |
| image | Text | Docker image used |
| ip | String(100) | Private 6PN IPv6 address |
| created_at | DateTime | Creation timestamp |
| destroyed_at | DateTime | Destruction timestamp |
| session_id | String(50) | Currently assigned session |
| cost_cents | Integer | Calculated cost at destruction (based on hot seconds) |
| hot_since | DateTime | When machine last entered a running state (hot/assigned) |
| total_hot_seconds | Integer | Accumulated total running time in seconds |
| state_changed_at | DateTime | When `pool` last changed, from the database clock (null for older rows). Orders the destroy queue |
| generation | Integer | Incremented on every state transition; server default 0. Guards a later write against a machine that moved on |

### `sessions`
| Column | Type | Description |
|--------|------|-------------|
| id | String(50) PK | Session ID (`sess_...`) |
| machine_id | String(50) | Assigned machine |
| status | String(20) | `pending`, `live`, `released` or `lost`. A session whose TTL ran out is `released` with reason `ttl_expired`; no row is ever written as `expired`. The resolve endpoint reports `expired` for a live session past its `expires_at`, as a computed status only. |
| api_key | String(100) | Requesting API key |
| steel_session_id | String(100) | Steel Browser session ID |
| websocket_url | Text | WebSocket connection URL |
| viewer_url | Text | Steel's live viewer page (`/v1/sessions/debug` on the session's URL) |
| proxy_url | Text | Fly Proxy URL |
| ttl | Integer | Session TTL in seconds |
| created_at / started_at / expires_at / released_at | DateTime | Lifecycle timestamps |
| release_reason | String(50) | Why session ended: `user_release`, `admin_release`, `ttl_expired`, `admin_stop`, `admin_destroy`, `pool_stopped`, `allocation_failed`; for a session a creation committed and never handed out, `client_gone` (the client disconnected), `create_deadline` (the request ran past its deadline), `create_cancelled` or `create_failed`; `lost` sessions carry the dead watcher's or the destroy processor's reason (`browser_not_ready`: the dead watcher found the session's browser no longer answering) |

### `session_extensions`
Tracks TTL extensions. Fields: `id`, `session_id` (FK), `extended_by`, `old_expires_at`, `new_expires_at`, `created_at`.

### `machine_state_transitions`
Audit log for every machine state change. Fields: `id`, `machine_id` (FK), `from_state`, `to_state`, `reason`, `created_at`.

### `pool_events`
General event log. Fields: `id`, `event_type`, `machine_id`, `session_id`, `details`, `created_at`.

### `boot_time_metrics`
Tracks machine start times. Fields: `id`, `machine_id`, `region`, `start_requested_at`, `started_at`, `health_ok_at`, `total_ms`, `created_at`.

### `pool_config`
Single-row configuration (`id` = 1). Fields: `id`, `desired_pool_size`, `warm_pool_min`, `max_burst_size`, `default_region`, `machine_size`, `machine_memory_mb`, `browser_image`, `paused`, `updated_at`. Migration 0002 inserts the row if it is missing; see [Pool sizing and the `pool_config` row](#pool-sizing-and-the-pool_config-row).

### `worker_leases`
Named leases for the background workers. Fields: `name` (PK), `holder`, `expires_at` (UTC, database clock). One row, `workers`, says which control-plane instance runs the workers; see [Multiple Control-Plane Instances](#multiple-control-plane-instances).

---

## Configuration

All configuration is via environment variables (set as Fly.io secrets):

### Required
| Variable | Description | Example |
|----------|-------------|---------|
| `DATABASE_URL` | PostgreSQL connection string. There is no default, so nothing ever falls back to some local database: the server, the migration runner (the release command) and Alembic refuse to start without it, or with it empty, and print one line naming it. Read from the environment or from a `.env` file in the working directory; the environment wins. | `postgresql+asyncpg://...` |
| `FLY_API_TOKEN` | Fly API token for Machines API | `fly_...` |
| `API_KEYS` | Comma-separated consumer API keys | `key1,key2,key3` |
| `ADMIN_TOKEN` | Admin dashboard authentication token | `secret-admin-token` |
| `INTERNAL_API_TOKEN` | Shared secret between the control plane and the proxy. Guards `/internal/*` and the proxy's direct machine-ID route. Must be set to the same value on `fleet-control` and `fleet-proxy`; the internal API refuses all requests while it is unset. | `openssl rand -hex 32` |

### Optional (with defaults)
| Variable | Default | Description |
|----------|---------|-------------|
| `FLY_APP_NAME` | _(set by Fly)_ | Used to detect internal API URL |
| `FLY_BROWSER_APP` | `fleet-browsers` | Fly app name for browser machines |
| `FLY_ORG` | _(empty)_ | Fly organization slug |
| `BROWSER_IMAGE` | `registry.fly.io/fleet/steel-browser:latest` | Image for new browser machines. The default is a tag, not a pinned image: deployments set a digest. `pool_config.browser_image` overrides it when set. See [Browser image](#browser-image). |
| `WARM_POOL_MIN` | `5` | Machines kept running (hot) at all times |
| `DESIRED_POOL_SIZE` | `20` | Total machines (hot + cold) to maintain |
| `MAX_BURST_SIZE` | `5` | Max machines to create/start per cycle |
| `MACHINE_SIZE` | `shared-cpu-2x` | Fly machine size preset |
| `MACHINE_MEMORY_MB` | `2048` | Machine memory in MB |
| `DEFAULT_REGION` | `iad` | Default Fly region |
| `DEFAULT_SESSION_TTL` | `600` | Default session TTL (10 min) |
| `MAX_SESSION_TTL` | `3600` | Maximum session TTL (1 hour) |
| `STEEL_PORT` | `3000` | Port Steel Browser listens on |
| `API_PORT` | `8080` | Control plane listen port |
| `BROWSER_PROXY_DOMAIN` | _(empty)_ | Proxy domain for session URLs (e.g., `vibesite.app`). When set, URLs use `{session_id}.{domain}` subdomains routed through the Go proxy. **Required on Fly:** without it there is no per-session URL, so session creation returns 503. Leaving it empty is allowed for local development only, where every session shares the browser app's public URL. |
| `HOURLY_RATE` | `0.0092` | USD/hr for cost calculation |
| `ASSIGNED_PROBE_ENABLED` | `true` | Whether the dead watcher looks at the browsers of assigned machines (one readiness look per machine per pass) and ends a session whose browser has stopped answering: three not-ready answers in a row, at least 30 seconds apart, typically 60 to 75 seconds from a hang. `false`: no assigned machine is probed and the watcher behaves as it did before. See [The browser's boot](#the-browsers-boot). |
| `CORS_ALLOWED_ORIGINS` | _(empty)_ | Comma-separated exact origins (`https://app.example.com`) whose pages may call the API from a browser. Empty: none, and no CORS headers at all. `*`, `null`, anything but an exact origin, or an origin not written the way browsers send it (for example `https://App.example.com` or `https://app.example.com:443`) stops the process at startup. See [CORS](#cors). |

### Upstream `Host` header (`fleet-proxy`)

The proxy sends `Host: localhost` to browser machines. Steel hands a WebSocket upgrade to Chromium's DevTools endpoint with the `Host` header unchanged, and Chromium refuses any `Host` that is not an IP address or `localhost`: the handshake fails with a 500 and the body `Host header is specified and is not an IP address or localhost.` Flycast routes by the app's private address and the `fly-force-instance-id` header, not by `Host`, so the value does not affect routing. This was found on real Fly in December 2026: with `<app>.fly.dev` as the upstream `Host`, plain HTTP reached the machine and every CDP WebSocket failed. The unit tests' and the e2e suite's fake browsers apply the same rule.

### Proxy timeouts and limits (`fleet-proxy`)
The Go proxy bounds how long a client or a browser machine can hold a connection without making progress. Every limit has a default and can be overridden with an environment variable on `fleet-proxy` (`fly secrets set` or `[env]` in `proxy/fly.toml`). Durations use Go's syntax with a unit (`10s`, `2m`, `1m30s`). A bare number is refused, with one exception: `0`, which Go reads as zero; only `PROXY_SHUTDOWN_TIMEOUT` accepts zero, and `PROXY_SHUTDOWN_TIMEOUT=0` means no drain. A value that does not parse or is out of range stops the proxy at startup with a message naming the variable, and the limits in effect are logged at startup.

| Variable | Default | Range | What it bounds |
|----------|---------|-------|----------------|
| `PROXY_READ_HEADER_TIMEOUT` | `10s` | 1s to 2m | Time for a client to send the request line and all headers, from the start of the request. A slow-header (slowloris) client, stalled or trickling, is disconnected. |
| `PROXY_IDLE_TIMEOUT` | `120s` | 1s to 1h | How long an idle keep-alive connection stays open between requests. |
| `PROXY_MAX_HEADER_BYTES` | `65536` | 4096 to 1048576 | Size of the request line plus headers. Larger requests get `431 Request Header Fields Too Large`. Go allows about 4 KiB over the limit before refusing. |
| `PROXY_BODY_IDLE_TIMEOUT` | `30s` | 1s to 10m | Longest the proxy waits on the client for more of a request body it is proxying to a machine. The deadline is armed afresh for every read, so a slow but steady upload is never cut, and only time spent waiting on the client counts: dialling the machine, or a machine that reads slowly or answers late, never turns into a `408` (those stay `502`/`504`). A client that stops sending gets `408` with `{"error":"request_timeout","message":"request body timed out"}`, the connection is closed, and the request to the machine is abandoned (log line: `Request body stalled for session <id>, machine <id>`). |
| `PROXY_UPSTREAM_HEADER_TIMEOUT` | `60s` | 1s to 10m | Wait for a browser machine's response headers, from when the request (body included) has been sent. A machine that accepts the connection and never answers gives the client `504` with `{"error":"upstream_error","message":"browser timed out"}` and a log line with the full error (`Proxy error for session <id>, machine <id> (504): net/http: timeout awaiting response headers`). Generous because Steel's own endpoints can be slow on first use. |
| `PROXY_SHUTDOWN_TIMEOUT` | `4s` | 0s to 5m, and below `PROXY_KILL_TIMEOUT` | Drain on `SIGINT`/`SIGTERM` (Fly sends one on deploy and stop): the proxy stops accepting connections, lets requests in flight finish for up to this long, then closes the rest. A second signal during the drain stops the proxy at once. |
| `PROXY_KILL_TIMEOUT` | `5s` | 1s to 5m | Must equal `kill_timeout` in `proxy/fly.toml`, which is not set there, so Fly's default of 5 seconds applies; Fly sends `SIGKILL` when it runs out. The proxy refuses to start unless the drain is shorter. To drain for longer, raise `kill_timeout` in `proxy/fly.toml` and set this variable to the same value. |
| `PROXY_SESSION_RECHECK_INTERVAL` | `30s` | 1s to 10m | How often a request that stays open (a WebSocket, a streamed response) resolves its session again; it is closed once the session is definitely over. See [Session re-check](#session-re-check). |

There is deliberately **no whole-request read timeout and no write timeout**: they would cut uploads and response streams that run longer, and traffic here lasts as long as the session (up to an hour), ending when the machine stops or the client leaves. Slow clients are bounded instead by inactivity: the header timeout, the body idle timeout and the keep-alive idle timeout. A response being written to a client has no deadline. When the proxy answers a request itself (the health check, an unknown or ended session, a bad internal token) while its body is still arriving, it closes the connection after answering rather than wait for the body. WebSockets (CDP, the browser viewer) are not limited by any of these once the upgrade has succeeded: the upgrade request has no body, the response header timeout ends with the `101`, and the connection then has no deadline. WebSockets are not drained on shutdown; they close when the process exits.

Other upstream failures are `502` with the message `browser unreachable`. The response body never carries the error's text, which names internal addresses (Flycast, the machine); the log line does. A client that goes away before the machine answers is not an upstream failure: it is logged in one line (`Client closed the request before the machine answered`) and recorded as `499`, never `502`. A request cut off because the drain ran out is logged as `Request cut off by shutdown before the machine answered` and recorded as `503`. The proxy's other fixed limits are unchanged: 5 seconds for a resolve call to the control plane, 10 seconds to connect to a browser machine (a connect timeout is also answered `504`), and 90 seconds for an idle pooled upstream connection.

**Known limit.** A browser machine that accepts the connection but never reads a request body larger than the socket buffers blocks the proxy's write to it with no deadline: `PROXY_UPSTREAM_HEADER_TIMEOUT` starts only once the request has been fully written, and `PROXY_BODY_IDLE_TIMEOUT` only bounds waiting on the client. The request is held until the client gives up, which cancels it and closes the upstream connection. The machine, not the client, has to misbehave for this to happen.

#### Session re-check

A session is resolved when a request for it arrives; a request that then stays open would outlive the session, since only the machine's stop closes it and a stop that keeps failing is resent by the dead watcher only about 90 seconds after the release. So while a request on the public route is open, the proxy resolves its session again every `PROXY_SESSION_RECHECK_INTERVAL`, asking the control plane each time (live answers are never cached, and the negative cache is not consulted). The first re-check comes after a random delay of half to one interval, so connections opened together do not re-check together; each later one an interval after the previous answer. That is one resolve per interval per open connection; short requests finish before their first re-check and cost nothing extra.

**Observed on real Fly (13 December 2026).** With a WebSocket open, a release answered in 1.2 seconds with `stop_confirmed: true`, and the proxy closed the connection 3 seconds after the `DELETE` ("Closing the connection for session ...: session ended (status: released)"). The client saw the WebSocket end 10 to 15 seconds after the release: the machine's stop did not close the client's connection by itself, and Fly's edge passed the proxy's close on only after that delay (there is no WebSocket close frame, so clients see an abnormal closure, 1006). So on real Fly it is this re-check, not the machine's stop, that ends a released session's open connections, and a client may hold a dead connection for up to about 15 seconds more.

The connection is closed only on a definite answer: the session is ended or expired (`session_not_active`), unknown (`session_not_found`), no longer attached to a machine (`session_machine_unbound`), or live on a different machine. The proxy cancels the request, which closes both the client's and the machine's connection, and logs `Closing the connection for session <id>, machine <id>: <why>`. A request still waiting for the machine's response headers is answered `410` (`session ended`). Anything else, a control plane that cannot be reached or does not answer in 5 seconds, a `5xx` (503 `session_busy` included), a `401`/`403`, or an answer that is not the control plane's, keeps the connection open and is logged as `Re-check of session <id>, machine <id> got no answer`: an outage of the control plane never cuts live sessions. That line, and the proxy's resolve failure lines (`Backend resolve error ...`, `Backend resolve for <id> returned HTTP <code>`), are each written at most once every 10 seconds during such an outage, the next one saying how many were left out (`(and N more like it in the last 10s)`). Resolve calls use their own connection pool, keeping up to 64 idle connections to the control plane, so the re-checks of many open connections reuse connections rather than dial. The internal machine route has no session and is not re-checked. Together with the retried stop, a released session's connections are closed within the interval even when Fly's stop keeps failing.

### Pool sizing and the `pool_config` row
`DESIRED_POOL_SIZE`, `WARM_POOL_MIN`, `MAX_BURST_SIZE`, `DEFAULT_REGION`, `MACHINE_SIZE` and `MACHINE_MEMORY_MB` seed the `pool_config` row once: migration 0002 inserts the row with their values at the time it runs, if the row does not exist yet (`browser_image` is left empty, `paused` false). From then on **the row wins**: the replenisher reads desired size, warm minimum, burst size and region from the row, and changing these variables has no effect until the row is changed or deleted. Before this migration the row existed only if someone had paused or resumed the pool, and those endpoints created it with the model defaults (20, 5, 5, `iad`), not with the environment's values; such a row is kept as it is. After the migration the row always exists. `BROWSER_IMAGE` keeps applying for as long as the row's `browser_image` is empty, and `MACHINE_SIZE` is still read from the environment when machines are created.

---

## Deployment

### Prerequisites
- [Fly.io account](https://fly.io)
- `flyctl` CLI installed
- Steel Browser API image (`ghcr.io/steel-dev/steel-browser-api`) accessible from Fly, and the digest of the version to run (see [Browser image](#browser-image))

### First-Time Setup

```bash
# 1. Create control plane app
fly launch --name fleet2-control --region iad --no-deploy

# 2. Create browser machines app (empty — machines created via API)
fly apps create fleet-browsers --org <your-org>

# 3. Deploy the Go proxy
cd proxy
fly launch --name fleet-proxy --region iad --no-deploy
fly secrets set --app fleet-proxy \
  PROXY_DOMAIN=vibesite.app \
  FLY_BROWSER_APP=fleet-browsers \
  FLYCAST_ADDR="[fdaa:...]:80" \
  BACKEND_URL=http://fleet-control.internal:8080 \
  INTERNAL_API_TOKEN=<same value as on fleet-control>
fly deploy --app fleet-proxy
cd ..

# 5. Provision PostgreSQL
fly postgres create --name fleet-db --region iad --vm-size shared-cpu-2x
fly postgres attach fleet-db --app fleet-control

# 6. Set secrets. BROWSER_IMAGE names a digest, never a tag: see "Browser image"
fly secrets set --app fleet-control \
  FLY_API_TOKEN=$(fly tokens create deploy --app fleet-browsers) \
  FLY_BROWSER_APP=fleet-browsers \
  API_KEYS=your-api-key-here \
  ADMIN_TOKEN=your-admin-token \
  INTERNAL_API_TOKEN=<generate with: openssl rand -hex 32> \
  BROWSER_IMAGE=ghcr.io/steel-dev/steel-browser-api@sha256:<digest> \
  BROWSER_PROXY_DOMAIN=vibesite.app

# 7. Deploy (the image builds the dashboard itself; the release command
#    creates the schema before the app starts)
fly deploy --app fleet-control
```

### Subsequent Deploys

Follow the **[runbook](docs/runbook.md)**: the deploy steps and what to check afterwards, pool operations, rolling back, what normal looks like on the live apps, what each symptom means, and backup and restore. In short:

```bash
# Control plane (the image builds the dashboard itself), from the repository root
fly deploy --app fleet-control --strategy rolling --image-label "main-$(git rev-parse --short HEAD)"

# Proxy (only if proxy code changed; its restart closes open session connections)
(cd proxy && fly deploy --app fleet-proxy --image-label "main-$(git rev-parse --short HEAD)")
```

The rest of this section is the reasoning behind those steps.

The state-change rework (the guarded transitions, the dead watcher and destroy queue, and the three-phase allocation, creation and release) is one deploy unit with no overlap of old and new code: stop the old instance before the new one starts. Before rolling back past it, queue every `provisioning` row for destroy (`UPDATE machines SET pool = 'destroy_queue' WHERE pool = 'provisioning'`): the older code does not know that state.

**Shutdown on deploy.** Fly sends SIGINT to the control plane on a deploy or restart and kills it after `kill_timeout`, which `fly.toml` sets to 90 seconds instead of Fly's default 5. The server stops accepting connections and lets requests in flight finish for up to 60 seconds (`GRACEFUL_SHUTDOWN_SECONDS` in `app/serve.py`). That is enough for a synchronous `DELETE /sessions/{id}`: up to 5 seconds waiting for its first lock, then at most 45 waiting for the machine to stop. Requests still running after 60 seconds are cancelled; a session creation cut off that way leaves rows the dead watcher recovers, and ends a session it may have committed in the background. Then the server cancels the workers and waits up to 10 seconds for them, and meanwhile waits up to 15 seconds for session creation's background clean-ups (`CREATION_CLEANUP_SECONDS`, cancelling what is left), before it releases the worker lease so another instance can take over at once, and closes its database connections, each step bounded. An idle instance stops in about a second; only a deploy that catches long requests in flight takes longer.

**HTTPS on the control plane.** Every response carries `Strict-Transport-Security: max-age=31536000`, added by a plain ASGI middleware (`StrictTransportSecurityMiddleware` in `backend/app/main.py`). Keep every middleware plain ASGI: Starlette's `BaseHTTPMiddleware` (`@app.middleware("http")`) makes `request.is_disconnected()` answer False for ever, and session creation relies on it to leave no session for a client that has gone (`tests/test_create_bounds.py` serves the real app with uvicorn to check). Fly's documentation says not to combine `force_https` with Flycast ("Flycast is HTTP-only"), so the proxy reaches the control plane over the private network: `BACKEND_URL = "http://fleet-control.internal:8080"` in `proxy/fly.toml`. That traffic goes machine to machine over Fly's WireGuard mesh, bypassing the Fly Proxy, and carries the internal token. The private network is IPv6 only, so the image runs `python -m app.serve`, which listens on one dual-stack socket (IPv6 and IPv4) on port 8080; uvicorn's own `--host` binds a single address family. `fly.toml` sets `force_https = true`, so plain HTTP to the control plane's public address is redirected to HTTPS; it was turned on in a separate deploy after the proxy had moved off Flycast, and must stay off on any deploy where the proxy still uses Flycast. Deploy the control plane first, then the proxy: the old proxy still reaches the new control plane over Flycast, while the new proxy could not reach the old one, which listens on IPv4 only. If `BACKEND_URL` is also set as a proxy secret, the secret wins: read it first (`fly secrets list --app fleet-proxy`), then set it to the control plane's real app name (`http://<control-app>.internal:8080`) or unset it.

The worker lease goes out the same way, with no overlap: an instance of older code runs its workers without the lease. From that deploy on, a second control-plane instance is safe (see [Multiple Control-Plane Instances](#multiple-control-plane-instances)); after a deploy, check that `worker_leases` names a holder of the new version.

### Browser image
New browser machines are created from `pool_config.browser_image` when that column is set, and from `BROWSER_IMAGE` otherwise. Pin whichever one applies by digest (`name@sha256:...`). A tag such as `:latest` can be moved to a different image at any time, so machines created a minute apart could run different browsers; a digest always names the same image. The control plane logs a warning at startup when the image new machines would get is not pinned by digest. The default in `backend/app/config.py`, `registry.fly.io/fleet/steel-browser:latest`, is a tag and triggers that warning.

```bash
# The digest the tag points to now (the "Digest:" line)
docker buildx imagetools inspect ghcr.io/steel-dev/steel-browser-api:latest

fly secrets set --app fleet-control \
  BROWSER_IMAGE=ghcr.io/steel-dev/steel-browser-api@sha256:<digest>
```

`pool_config.browser_image` is empty after the migrations and no endpoint sets it. If someone has set it, it overrides `BROWSER_IMAGE`, so it must be pinned too; set it to a digest, or to `''` to fall back to `BROWSER_IMAGE`:

```sql
UPDATE pool_config SET browser_image = 'ghcr.io/steel-dev/steel-browser-api@sha256:<digest>' WHERE id = 1;
```

A new image applies only to machines created after the change. **Existing machines keep the image they were created with**: starting and stopping a machine does not change its image, and nothing replaces running machines. They move to the new image only as they are destroyed and the replenisher creates replacements. The startup warning reflects the settings when the process started; a later change to the row is not checked until the next restart.

### Migrations
The schema is managed by Alembic (`backend/alembic/`). `fly.toml` runs the migration runner as the release command (`[deploy] release_command = "python -m app.db.migrate"`): Fly runs it in a temporary machine with the app's secrets before the new version starts, and a non-zero exit stops the deploy with the running version untouched. Migrations must stay additive, because the previous release keeps serving while they run. The runner needs Postgres 12 or newer and refuses an older server. It needs `DATABASE_URL` too: without it, or with it empty, it exits 1 with one line naming it, before contacting any database, so a release without the secret stops the deploy.

What the runner does with the database at `DATABASE_URL`:

| It finds | It does |
|----------|---------|
| The newest revision in `alembic_version` | Nothing: reports `current` |
| An older revision this release knows | Upgrades to the newest revision |
| No application tables | Creates the schema by upgrading from empty |
| Application tables but no revision (no `alembic_version`, or an empty one), matching the baseline | Stamps baseline revision `0001` and upgrades, in one transaction. This adopts a database created by the old `create_all` startup with its data in place |
| Application tables but no revision, differing from the baseline | Prints the differences and exits 3. Nothing is changed |
| A revision this release does not know | Exits 4. Nothing is changed |

Application tables are found the way the app's queries find them, through the connection's `search_path`; a table with the same name in a schema the search path does not reach is not the application's. Tables a migration creates (`alembic_version`, `worker_leases`) go where Postgres puts any new unqualified table: the first schema of the search path that exists.

The baseline comparison covers tables, columns, types, nullability, server defaults (each integer `id` with a SERIAL sequence must still be backed by a sequence owned by the column, or be an identity column; no other column may have a default), primary keys, indexes (columns, uniqueness, access method, ordering, operator class, collation, partial predicate, validity), foreign keys (columns, the target table itself rather than a same-named one elsewhere, `ON DELETE`/`ON UPDATE` actions, match type, deferrability, validity), and anything else attached to a baseline table: unique, check or exclusion constraints, triggers, rules, row-level security and policies, inheritance children or parents, and partitioning.

Before it changes anything, the migration transaction takes a Postgres advisory lock, so only one runner migrates at a time, and reads the state again on its own connection. If it differs from what the first inspection saw (another runner got there first, or someone altered the schema in between), the runner exits 6 and nothing is changed. It then takes the locks the final version update will need on `alembic_version`, so any wait for them happens before `machines` is touched. After the migrations, and before the transaction commits, it checks the result: the recorded revision must be the newest one, and every table and column the models define must exist with the expected type and nullability. If not, the whole transaction is rolled back and the runner exits 7. Anything extra, such as an index an operator added, does not fail this check. The lock timeout (5 seconds) is set inside that transaction, so it also holds behind a transaction-mode connection pooler. When a lock is not granted in time (for example behind a long worker transaction), or Postgres cancels the migration to break a deadlock, the attempt is rolled back and retried, up to 5 attempts, then the runner exits 5. `--lock-timeout` must be at least 1ms (`0` would disable the bound). `python -m app.db.migrate --help` lists the options.

Limits, by design:
- **The schema check is structural.** It does not validate sequence bounds, object ownership, privileges or storage parameters.
- **The shape of a pre-existing `alembic_version` table is not validated.** The check after the migrations (exit 7) is the defence against one that misbehaves.
- **There is no table-lock protocol against other sessions running DDL during a migration.** Only runners are serialised, by the advisory lock. Do not alter the production schema by hand while a deploy is running.

During a release that runs migration 0002:
- **Do not pause or resume the pool while the release command runs.** The previous release's pause and resume read the `pool_config` row and insert it if it is missing. If the migration inserts the row in between, that one pause or resume request fails with a unique-key error and has to be repeated.
- **Machine queries pause briefly, twice.** `machines` is altered last, so nothing else is waited for while it is locked. First, while the `ALTER TABLE` waits for transactions already reading `machines`, new machine queries queue behind it; the lock timeout (5 seconds) bounds that wait per attempt, and an attempt that times out is rolled back and retried. Then, once granted, the exclusive lock is held through the two `ALTER TABLE` statements, the version update, the check of the result and the commit. The timeout bounds each wait for a lock, not the total time traffic can be delayed across retries.

Adopting an existing production database: the runner only adopts a database that matches the baseline exactly. An older live schema may lack `machines.hot_since` and `machines.total_hot_seconds` (added to the models after the first tables were created), or have them with a server default if they were added by hand. The runner then refuses (exit 3) and lists the differences; reconcile the schema by hand with the baseline (`backend/tests/pg/sql/create_all_f367f33.sql` shows it exactly) and deploy again. Find this out before deploying with `--check`.

#### Checking a database before the first deploy
Run the release's runner in check mode against the production database before the first deploy that includes migrations:

```bash
cd backend
DATABASE_URL=<a URL that reaches the database> python -m app.db.migrate --check
```

Use the code of the release you are about to deploy (a checkout of it, or its image), so the runner knows the same revisions. `DATABASE_URL` must be in the form the app uses (`postgresql+asyncpg://...`) and reach the database from wherever you run it. Check mode changes nothing: it reads the database in a read-only transaction (the server refuses any write in it), calls no Alembic command, stamps nothing and takes no migration lock. A read blocked by a lock is retried like a real run.

The result is an initial classification, not a dry run. It does not prove that the release machine can reach the database or has the rights to alter tables, and a real run can still meet lock contention (it retries, then exits 5) or a change made after the check.

How to read the result:

| Exit | Last line | Meaning |
|------|-----------|---------|
| 0 | `check: adopted` | The tables match the baseline. A real run would plan to stamp `0001` and upgrade, in one transaction |
| 0 | `check: upgraded` / `check: current` / `check: created` | Already versioned (an older revision, or the newest one), or no application tables at all. A real run would plan to go ahead. `current` reports the recorded revision only; it does not re-verify the tables |
| 3 | `check: a real run would stop here (exit 3)` | Schema drift. The lines starting with `-` list each difference from the baseline; the deploy would stop with nothing changed |
| 4 | `check: a real run would stop here (exit 4)` | `alembic_version` names a revision this release does not know. Is the database ahead of this code? |
| 5 | `check: a real run would stop here (exit 5)` | Every attempt to read waited longer than the lock timeout, behind a transaction holding a table exclusively (a migration running at that moment?). Run the check again later |
| 1 | an error | The check could not run: for example the database is unreachable, or older than Postgres 12 |

The most likely drift on a database whose hot-time columns were added by hand is a leftover default, because a `NOT NULL` column cannot be added to a table with rows without one:

```
  - column machines.total_hot_seconds is INTEGER NOT NULL DEFAULT 0, expected INTEGER NOT NULL
```

Clear it, then run the check again until it reports `adopted`. Removing a default takes an exclusive lock on `machines`, and a bare `ALTER TABLE` would queue behind the long transactions the running workers hold, blocking every machine query behind it. Bound the wait:

```sql
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE machines ALTER COLUMN total_hot_seconds DROP DEFAULT;
COMMIT;
```

If it fails with `canceling statement due to lock timeout`, nothing was changed: run it again, at a quieter moment if it keeps failing. Dropping the default is safe while the current release runs: it always writes `total_hot_seconds` itself. Reconcile any other reported difference against the baseline the same way, and take the backup the rollout plan asks for first.

Downgrading below the baseline (`alembic downgrade base`) is refused: it would drop every table and its data.

Changing the schema:
```bash
cd backend
# Against a scratch database at head, generate a revision and review it
DATABASE_URL=postgresql+asyncpg://fleet:fleet@localhost:5432/fleet_scratch_test alembic revision --autogenerate -m "describe the change"
# Fails if the models and the migrations disagree (CI runs this)
DATABASE_URL=... alembic check
```

### Local Development
```bash
# 1. Start PostgreSQL via Docker Compose
make db-up

# 2. Install Python + frontend dependencies. make install creates
#    backend/.venv with python3.11 (the version the image runs) and installs
#    both hash-locked requirement files
make install
make install-frontend

# 3. Create or upgrade the schema (DATABASE_URL from backend/.env, see below); run again after pulling new migrations
make migrate

# 4. Start backend (http://localhost:8080): the API only
make dev

# 5. Start the dashboard: the Vite dev server with HMR (http://localhost:5173),
#    which forwards API requests to the backend. Open the dashboard here.
make dev-frontend

# Run unit + stress tests (fast, no credentials, never touches Fly)
make test

# Run the Postgres tier against the Compose database (creates fleet_test)
make test-pg

# Run integration tests (creates real Fly machines: requires FLY_API_TOKEN, costs ~$0.001)
make test-integration

# Stop PostgreSQL
make db-down
```

Before `make migrate` and `make dev`, create `backend/.env` (git ignores it) with at least the Compose database's URL and your Fly token:

```bash
DATABASE_URL=postgresql+asyncpg://fleet:fleet@localhost:5432/fleet
FLY_API_TOKEN=fly_...
INTERNAL_API_TOKEN=...   # the proxy's value
```

`DATABASE_URL` has no default: without it, or with it empty, `make migrate` and `make dev` stop at once with `DATABASE_URL is not set or is empty: ...`. A variable exported in your shell overrides `backend/.env`. The backend no longer creates tables at startup: run `make migrate` first.

If port 5432 is already taken on your machine, move the Compose database to another host port with `FLEET_DB_PORT`, for example `make test-pg FLEET_DB_PORT=55432` (the same variable works with `make db-up`), and use that port in `DATABASE_URL` too.

The control-plane image builds the dashboard itself, so `docker build -f backend/Dockerfile .` works from a clean checkout with no local frontend build. The image serves it from `/app/static`. A checkout has no bundle (`backend/static/` is ignored), so `make dev` serves the API only and the dashboard comes from the Vite dev server. Both images run as an unprivileged user (uid 10001) and write nothing to disk.

#### Dependencies
Python dependencies are locked with hashes. The ranges live in `backend/requirements.in` (runtime) and `backend/requirements-test.in` (tests); `make lock` compiles them with [uv](https://docs.astral.sh/uv/) into `backend/requirements.txt` and `backend/requirements-test.txt`. Never edit the lock files by hand. The image installs `requirements.txt` only, with `--require-hashes`, so it holds no test package and every build of a commit installs the same files; CI and `make install` install both. Runtime and test packages are resolved together, so a package both need gets one version and the image runs what the tests ran. `make lock` keeps the versions already locked; `make lock LOCK_ARGS=--upgrade` moves every package to the newest version its range allows. The base images in both Dockerfiles are pinned by digest too.

---

## What Has Been Built

### Backend — Complete
- [x] **FastAPI application** with async lifespan management (`main.py`)
- [x] **Pydantic Settings** configuration from environment variables (`config.py`)
- [x] **Authentication layer** — API key verification + admin token verification (`auth/dependencies.py`)
- [x] **Fly Machines API client** — Full CRUD: create, start, stop, destroy, get, list, wait_for_state, set_metadata, cordon, uncordon (`machine_service.py`)
- [x] **Pool Manager** — Three-phase session creation (hot claim with `FOR UPDATE SKIP LOCKED`, or a budgeted cold start on up to three machines), synchronous release, extension under the session row lock, admin stop/start/destroy, proxy registration with a claim re-check before each Fly call, all serialised with pool stop through the `pool_config` row (`pool_manager.py`, `machine_flows.py`)
- [x] **Session Service** — Steel Browser session create/delete/get via HTTP (`session_service.py`)
- [x] **Proxy Service** — Traffic routing via Fly cordon/uncordon + metadata tagging. Session-based URLs (`{session_id}.{domain}`) hide machine IDs from consumers (`proxy_service.py`)
- [x] **Internal API router** — `GET /internal/resolve/{session_id}` for proxy→backend session validation (internal token auth; only resolves a session while its machine is still assigned to it) (`routers/internal.py`)
- [x] **Public API router** — `POST /sessions`, `DELETE /sessions/{id}`, `PATCH /sessions/{id}/extend`, `GET /sessions/{id}` (`routers/sessions.py`)
- [x] **Pool status router** — `GET /pool/status` (`routers/pool.py`)
- [x] **Admin UI router** — Full dashboard API: machines CRUD, sessions CRUD, metrics, events, pool pause/resume (`routers/ui.py`)
- [x] **Analytics router** — Cost analytics (total cost, cost/session, hot time, utilization %), session analytics with daily breakdowns (`routers/analytics.py`)
- [x] **Database layer** — SQLAlchemy 2.0 async ORM with 7 tables, all CRUD operations, atomic claiming (`db/`)
- [x] **Replenisher worker** — Creates machines to maintain desired pool size (registered `provisioning`, `cold` only once Fly reports them stopped and set up), starts cold machines to maintain warm pool minimum; each machine and step in its own short transactions
- [x] **TTL enforcer worker** — Ends expired sessions one transaction each (expiry re-checked under the session lock), then stops their machines at most five at a time
- [x] **Destroy processor worker** — Processes the destroy queue oldest first in three phases (pop to `destroying` and commit, delete with no transaction open, finalise guarded on the pop's generation). Only marks `destroyed` after Fly confirms deletion; a 404 counts as deleted. Re-checks its claim right before the delete, and ends the session of a machine still linked to one. A failed delete stays `destroying` for the dead watcher to requeue. Calculates cost from actual `total_hot_seconds`.
- [x] **Dead watcher worker** — State drift reconciliation against the Fly Machines API, from a snapshot, one short transaction per repair, guarded on the snapshot's state and generation. Acts only on what a fresh read of the machine by ID confirms. Handles: orphan adoption into the destroy queue (60s grace, skips machines with no readable creation time, confirmed by a read by ID, no Fly mutation), billing leak prevention (claims cold-in-DB but running-on-Fly machines to `stopping`, then stops them), recovery of `provisioning`/`starting`/`stopping`/`destroying` rows past a 90-second deadline, a 10-minute bound on `stopping`, assigned-machine failure detection (ends the bound session as `lost` and clears the link in the same transaction), and health check failures.
- [x] **Hot-time tracking** — `hot_since` and `total_hot_seconds` columns on machines with automatic accumulation on every state transition. Enables utilization analytics (session time / hot time).
- [x] **Pydantic API models** — Full request/response models for all endpoints
- [x] **Health check endpoint** — `GET /health` (unauthenticated, never touches the database; Fly's routing check)
- [x] **Readiness endpoint** — `GET /ready` (unauthenticated): `SELECT 1` within a 1-second statement timeout and a 2-second deadline, one check at a time with its result reused for a second, 200 or 503 in the error format; with the admin token, the worker lease, whether this instance leads, and each worker loop's time since its last completed cycle
- [x] **Static file serving** — SPA served from `/static/` directory with catch-all route
- [x] **CORS** — Off by default; `CORS_ALLOWED_ORIGINS` allows exact origins only, without credentials; a wildcard stops startup (`main.py`, `config.py`)
- [x] **Error responses** — Every error carries `detail`, a stable `code` and a `request_id`; no exception text reaches a client; `X-Request-ID` round-tripped and on every log line; unhandled exceptions answer 500 `internal_error` (`errors.py`)

### Frontend — Complete
- [x] **Login gate** — Admin token input with validation against `/api/ui/dashboard` (`Layout.tsx`)
- [x] **Navigation** — Tab-based nav with Dashboard, Machines, Sessions, Metrics, Analytics
- [x] **Dashboard page** — Pool status cards (total, hot, cold, assigned, starting, stopping, destroy queue), active sessions, sessions today, avg boot time, pool pause/resume toggle
- [x] **Machines page** — Machine list table with status badges, start/stop/destroy actions per machine
- [x] **Sessions page** — Session list with status filtering, admin create/delete actions
- [x] **Metrics page** — Boot time metrics table
- [x] **Analytics page** — Cost and session charts using Recharts (daily breakdowns, totals, averages, utilization %, cost per session)
- [x] **Reusable components** — `Card`, `StatusBadge`, polling hook
- [x] **API client** — Typed fetch wrapper with Bearer auth from localStorage, auto-logout on 401/403
- [x] **Polling data fetching** — `usePolling` hook with 5-second refresh interval
- [x] **Production build** — Pre-built and bundled in `frontend/dist/`

### Proxy — Complete
- [x] **Go reverse proxy** — Lightweight HTTP proxy deployed as `fleet-proxy` on Fly.io (`proxy/main.go`)
- [x] **Session-based routing** — URLs use `{session_id}.{proxy_domain}` subdomains. The proxy validates sessions against the control plane's `/internal/resolve` endpoint before forwarding to the target machine via Flycast.
- [x] **Negative caching only** — Ended sessions are cached for 30s (bounded, in-memory). Live session → machine mappings are never cached: machines are reused, so a cached mapping could route a released session's URL to the next session on that machine. No external dependencies (stdlib only).
- [x] **Session re-check** — Open WebSockets and streamed responses re-resolve their session every 30 seconds and are closed when it is definitely over; a control plane that cannot answer never closes them. See [Session re-check](#session-re-check).
- [x] **Stale URL protection** — Requests for released/expired sessions return HTTP 410 Gone, preventing Fly.io from auto-starting stopped machines.
- [x] **Timeouts and graceful shutdown** — Header read, request body idle, idle keep-alive, header size and upstream response-header limits, and a drain on SIGINT/SIGTERM bounded below Fly's kill timeout; no whole-request read or write timeout, so WebSockets and streams last the session. See [Proxy timeouts and limits](#proxy-timeouts-and-limits-fleet-proxy).

### Infrastructure — Complete
- [x] **Dockerfile** — Multi-stage: a Node stage builds the dashboard, the Python stage serves it as static files. Builds from a clean checkout
- [x] **fly.toml** — Control plane deployment config (always-on, health checks, concurrency limits)
- [x] **docker-compose.yml** — Local PostgreSQL 16 for development (`make db-up`)
- [x] **Makefile** — Dev/test/build/deploy shortcuts including `db-up`, `db-down`, `install`, `install-frontend`
- [x] **.dockerignore** — Proper exclusions
- [x] **backend/.env** — Local development environment file, not committed (FLY_API_TOKEN, DATABASE_URL, pool sizing); see [Local Development](#local-development)

### Testing — 95 Tests, All Passing
- [x] **Test fixtures** — In-memory SQLite, seeded machines/sessions, mocked services (`conftest.py`)
- [x] **DB operation tests** — Machine claiming, session CRUD, pool operations (`test_operations.py`)
- [x] **Pool manager tests** — Session creation flow, release flow, extension (`test_pool_manager.py`)
- [x] **API endpoint tests** — Router-level testing (`test_api.py`)
- [x] **Machine service tests** — Fly API client tests with httpx mocks (`test_machine_service.py`)

#### Stress Tests (52 tests)
Each stress test simulates a specific real-world scenario with an in-memory SQLite database and mocked Fly API services, then verifies every case individually:

- [x] **Dead watcher reconciliation** (`test_dead_watcher.py` — 420 tests) — Every row of the reconcile table, as a pure decision and as a full pass; repairs decided from a fresh read by ID, bounded in time and at most four at a time, so an empty, partial, stale or garbled answer changes nothing; the 10-minute bound on `stopping`; the 90-second deadline for in-flight rows (just inside, at, and a null timestamp); stable states handled at once; the stop sent only after its claim is committed, never on a stale snapshot and never once the claim has been taken over, within a bounded Fly phase and never once the claim has reached its deadline; a failed stop leaving the row `stopping`; only the exact bound live session ending as `lost`; one failing repair not affecting the others; orphan adoption into the destroy queue, confirmed by a read by ID and with no Fly mutation (grace, name, unreadable `created_at`, a row inserted after the snapshot, `destroyed` tombstones requeued only for a live machine, odd field shapes falling back to settings). Runs on a SQLite file so a second session sees only committed data.
- [x] **Assigned browsers that stop answering** (`test_assigned_probe.py`) — on a fake clock: three not-ready looks at least 30 seconds apart end the session (`lost`, `browser_not_ready`) and queue the machine (`assigned_not_ready`), two do not, three closer together wait for the span; ready clears, unknown (500, 429, a transport error, a look out of time) neither counts nor clears, Fly's 408 is unknown for the assigned look (through the real `MachineService`) and still not ready for the start gate and the hot path, the assigned look sends the 10-second script and 12-second exec while the others send 3 and 5, a stale count is discarded, a new assignment of the machine starts from zero; a machine released or reassigned between the last look and the action is left alone; `ASSIGNED_PROBE_ENABLED=false` sends no exec; only `assigned` machines listed `started` and not repaired in the pass are looked at; at most five looks at once and the step's own bound, with the machines not reached first next pass; the counts kept across the loop's passes and dropped when it does not lead, and after a lapse in leadership (between passes, or one that stopped a pass with `NotLeader`), by the previous pass's epoch-bound check; `NotLeader` before a look sends nothing.
- [x] **Destroy processor** (`test_destroy_processor.py` — 26 tests) — The pop committed before the delete, no delete once the pop has been taken over or has reached its deadline, a hanging delete abandoned, the live session of a destroyed machine ended, a failed delete leaving the machine `destroying`, oldest-first order with unstamped rows first, the phase-3 guard refusing a machine that moved on, and cost from `total_hot_seconds`.
- [x] **Pool stop** (`test_pool_stop.py` — 17 tests) — Pause flag, every live session ended (more than 100), every machine not on the destroy path queued with its link cleared, `destroy_queue` rows keeping their place, running time left open, no Fly calls, the response counts, and resume.
- [x] **Phased flows, unit tier** (`test_phased_units.py`, `test_replenisher_flows.py`) — the cold-start retry never repeats a machine and aborts on a database error; the cold-start budget (start and wait end before the claim's deadline, a claim too old sends nothing); the release poll bound and unreadable poll answers never marked cold; the stop retried within the release limit (failing once then confirmed, failing until the limit and answered within it with `stop_confirmed` false, a hung attempt cut off and resent, a takeover or a lost lease between attempts ending the retries, a claim too old for another attempt); resolve and extend past `expires_at`; admin actions' accepted states; replenisher sizing, creation (`provisioning`, `skip_launch`, adoption, pause) and warm-up. Each runs on a SQLite file.
- [x] **Hot-time tracking** (`test_hot_time.py` — 10 tests) — Tests every state transition's effect on `hot_since` and `total_hot_seconds`: cold→hot (starts timer), hot→cold (accumulates), hot→assigned (no change — both running), assigned→cold (accumulates), hot→destroyed (final accumulation), cold→cold (no change), full lifecycle accumulation across multiple transitions, and legacy data with null `hot_since`.
- [x] **Replenisher pause guard** (`test_replenisher.py` — 6 tests) — Tests that the replenisher respects the pause flag: paused pool → no creation/starts, pause set mid-creation → stops creating immediately, pause set mid-warmup → stops starting immediately, normal creation when below desired size, normal warm-up of cold machines, and fallback to settings defaults when no pool config exists.
- [x] **Worker lease** (`test_leader_lease.py` — 41 tests) — The local deadline (taken from the start of the attempt, leader before it and not at it), the three outcomes of an attempt and of a release, nothing claimed that was not confirmed, holder IDs unique and within the column, the lease statements on SQLite, and the lifespan's order (stop admitting, cancel the workers, then release).
- [x] **Readiness** (`test_ready.py` — 64 tests) — 200 and 503 with exact bodies, the 503 in the error format with the request's ID, and no error text; 50 concurrent probes, admin and not, running one check on one connection; a probe within the cache running none, one after it a new one, a cached failure and the recovery seen after it; a departing caller not cancelling the shared check; the timeouts set before the query; a database that never answers, while connecting or querying, answered at the deadline with the check cancelled and closed in the background, and a slow close not waited for; any other caller (no, wrong, longer or non-Bearer token, an API key, no admin token configured) gets the basic body and never 401; the admin's lease (held here, held elsewhere, named here but no longer leading, no row, unreadable, read within what is left of the deadline) and per-loop cycle ages, also when not ready; `/health` untouched by a database outage and still Fly's only check; each loop recording a cycle that returns, and none that raised (an error or `NotLeader`) or did not run.
- [x] **Admin token** (`test_admin_auth.py` — 10 tests) — accepted only through the one constant-time comparison (`is_admin`); a wrong, longer, prefix or differently cased token refused 403 `invalid_admin_token` as before, missing credentials 401 `missing_credentials`, every token refused while none is configured; an admin route's refusal in the error format, before the database is touched.
- [x] **Worker gating** (`test_leader_gating.py` — 56 tests) — `NotLeader` from each gated helper and worker step with nothing sent, nothing different with no check given, and each loop touching neither the database nor Fly while the process does not lead.
- [x] **Lease review findings** (`test_leader_fixup.py` — 64 tests) — A cycle ends at any lapse even when leadership is regained; after an unconfirmed write a lapsed process backs off; a stalled statement, rollback or close does not hold an attempt, start or shutdown beyond its budget; "not held" takes effect before any clean-up; the unbound-session sweep is gated; the lifespan shuts down when something fails.
- [x] **Error responses** (`test_errors.py`) — Every route that used to send an exception's text, driven with an exception holding an internal URL and a private address: neither is in the body or the headers, both are in a log record with the response's request ID; outcome messages kept word for word; request IDs round-tripped and unsafe ones replaced; the 500 handler (no traceback, logged once, HSTS still sent), including for an exception raised in a middleware layer (same request ID in the body, the header and the log); the cause of an error raised inside an `except` without `from` is logged; the 422 shape; the codes of auth, framework and internal API errors.
- [x] **CORS** (`test_cors.py`) — No CORS headers on preflights or simple requests by default; an allowed origin's preflight and request answered without credentials; other origins (suffix, prefix, scheme and port variants, `null`) refused; `*`, `null`, non-origins and origins not in the form browsers send (uppercase, trailing dot, default port, userinfo, uncompressed IPv6) rejected when the settings load, with the form to write.
- [x] **Bounded dispose** (`test_dispose.py` — 8 tests) — `dispose_within` returns within its bound when `dispose()` never does, terminates the tracked connections only past the bound, and the lifespan releases the lease before disposing and still shuts down.

#### Test tiers and markers
`backend/pytest.ini` runs only the unit tier by default: it deselects the `integration` and `postgres` markers. A `-m` on the command line replaces that default, so each other tier runs only when asked for by name.

| Tier | Make target | Selection | Needs |
|------|-------------|-----------|-------|
| Unit (SQLite, mocks) | `make test` | default (`-m "not integration and not postgres"`) | nothing |
| Postgres | `make test-pg` | `-m postgres` | `TEST_DATABASE_URL` naming a database that ends in `_test` |
| Integration (real Fly) | `make test-integration` | `-m integration` | `FLY_API_TOKEN`; creates billed machines |

`make test` passes its marker filter explicitly as well, so it never creates Fly machines, whatever `FLY_API_TOKEN` the environment or `backend/.env` holds.

No tier needs `DATABASE_URL`. `tests/conftest.py` replaces whatever the environment or `backend/.env` holds with `postgresql+asyncpg://unit:tests@127.0.0.1:1/no_database` before any test imports the app: a literal loopback address on port 1, where nothing listens, with no name to resolve and no default port. A unit test that wrongly uses the app's own engine is refused at once instead of reaching a local database. The Postgres tier uses `TEST_DATABASE_URL` only. `tests/test_database_url.py` starts the server, the migration runner and Alembic as child processes without it, and with it empty, and checks each stops with the one line.

```bash
# Unit tier, by hand
cd backend && pytest -v

# Postgres tier against any Postgres you choose (the name must end in _test)
cd backend && TEST_DATABASE_URL=postgresql+asyncpg://fleet:fleet@localhost:5432/fleet_test pytest -m postgres -v

# Only integration tests
cd backend && pytest -m integration -v
```

#### Postgres Tier (`tests/pg/`)
The unit tier runs on in-memory SQLite, which compiles `FOR UPDATE` away, and its tests often share one session, so locking and concurrency go untested there. The Postgres tier runs against a real Postgres with independent connections and committed data. Every test under `tests/pg/` is marked `postgres` automatically.

- **Safety guard** — the fixtures drop, migrate and truncate tables, so they refuse any database whose name does not end in `_test`. The name is checked before connecting (on the database the driver will actually be given, so a `?database=` override counts) and again on `current_database()` after connecting. Without `TEST_DATABASE_URL` the tier skips.
- **Fixtures** (`tests/pg/conftest.py`) — `pg_engine` (clean database per test; the schema is built once per run by the migration runner from an empty database), `pg_sessions` (session factory, one connection per session), `pg_seed` (inserts rows and commits them).
- **Migration runner** (`tests/pg/test_migrate.py`) — every case in the table under [Migrations](#migrations), each on a scratch database of its own (`fleet_migrate_test`, created and dropped on the same server; `tests/pg/scratch.py`). Adoption starts from `tests/pg/sql/create_all_f367f33.sql`, the schema the old `create_all` startup produced.
- **Helpers** (`tests/pg/helpers.py`) — `make_machine` row builder; `Gate` and `gated` to hold a call at a chosen point while the test arranges an interleaving; `run_together` to start N callers at the same moment.
- **Reconciliation** (`tests/pg/test_reconciliation.py`) — a machine claimed after the watcher's snapshot is not stopped; a machine whose delete always fails does not block the queue; a delete answering 404 finalises with a cost; no connection is checked out during any Fly call of the watcher or the destroy processor; pool stop and start commit before responding; pool stop takes the `pool_config` lock before any other and ends every session before it locks a machine. Lock order against pool stop is in `tests/pg/test_lock_order.py`.
- **Assigned browsers that stop answering** (`tests/pg/test_assigned_probe.py`) — three not-ready passes move the machine to `destroy_queue` (`assigned_not_ready`) and end its session as `lost` (`browser_not_ready`) in one transaction; the action guarded on the generation the looks were counted under (a machine reassigned meanwhile is left alone); a session no longer live keeps its own end.
- **Review findings** (`tests/pg/test_review_findings.py`) — a stop is not sent for a claim pool stop, the processor or an allocation took over; adoption against an uncommitted registration and a registration that loses to adoption; the processor locks the session before the machine; pool stop locks no machine until it holds every session; pool stop behind a held lock answers 503 with nothing changed; watcher repairs and processor steps behind a held lock are skipped.
- **Phased flows** (`tests/pg/test_phased_flows.py`) — concurrent requests assign each machine once; no pooled connection is checked out during any Fly call of creation, release, the replenisher, the TTL enforcer, the admin actions or the routes; an allocation holding the shared `pool_config` lock makes pool stop wait, and one that starts after pool stop is refused; pool stop during a cold start (before the start, before phase 3) and during a creation leaves the machine queued for destroy with nothing more sent to Fly; a takeover between cordon and stop, uncordon and metadata, and stop and the `DOMAIN` update stops the second call; a stale session's release sends nothing; two releases stop once; `cold` only after Fly reports `stopped`; a creation that loses to adoption provisions nothing; an extend between the enforcer's scan and its release keeps the session alive, and an extend waits for a release; the enforcer and pool stop do not deadlock; a process stopped after phase 1 of each flow leaves a row the dead watcher ignores before the deadline and recovers after it; lock waits that run out answer 503 with nothing applied.
- **Hot check** (`tests/pg/test_hot_check.py`; unit tier in `tests/test_hot_check.py`) — each Fly answer to the hot claim's read (`started`, `stopped`, 404, `destroyed`, an error, a read that runs out) leaves the machine `assigned`, `cold`, `destroyed` or `starting`, with the allocation going on to the next machine; one read per hot allocation, with no pooled connection checked out during it; a claim taken over during the read is not assigned; concurrent allocations (2 on 2 hot machines, 8 on 4, a hot and a cold one at once) never assign or read one machine twice; a skip's write and the return of a checked machine to `hot` carry the creation timeouts. Unit: other states (`stopping`, `suspended`) left `starting`, an answer that is not definite (an error, a timeout, another state) ending the hot path at once with the other hot machine untouched, the attempt limit then the cold path, no further hot machine or cold start without room for it in the deadline, a failed read with nothing cold, a pool paused during the read, a client gone before the commit returning the machine to `hot`.
- **Creation bounds** (`tests/pg/test_create_bounds.py`; unit tier in `tests/test_create_bounds.py`) — every creation transaction carries the statement, idle-in-transaction and lock timeouts; a database that stops answering (through a relay that holds both directions) for longer than the deadline is answered 504 at the deadline, with nothing committed: before the hot claim the machine stays hot, and after it (inside the session's transaction) the machine stays `starting`, as its committed claim left it, for the dead watcher; a client gone before the commit leaves nothing; a client gone while the server's answer to the commit is held gets its session released (`client_gone`) and the machine stopped to `cold`; a commit that lands after the deadline cut it off is found and ended (`create_deadline`), and so is one only delivered once the stall ends, while one that never arrives (the connection cut) leaves no session, and the machine `starting` for the dead watcher; the session insert and the return of a started machine are bounded too. Unit: shutdown waiting for the clean-ups before closing the HTTP client and cancelling one past the bound, a clean-up cut off after its commit finishing its own stop, the deadline's budget, the cold path returning the started machine, the three client checks, the deadline before and after the commit, retries and the TTL bound of the clean-up, the 504 and 499 answers, the route passing its disconnect check, log lines carrying the request ID.
- **Phased flows, fixup 1** (same file) — resolve confirms an expiry under the session lock (an extend committing between its read and its clock, an extend holding the row uncommitted, a lock held past 2s answering 503 `session_busy`); pool resume behind a shared lock answers 503 with the flag unchanged; the replenisher sends no create after pool stop commits; a transient uncordon failure succeeds on retry, a persistent one ends the session, stops the machine and answers 502, a takeover between attempts sends nothing further; the watcher's sweep ends unbound live sessions (the legacy two-sessions-one-machine state, cold/missing/unlinked machines) and leaves bound ones, a sweep racing a release does not end the session twice, extend refuses an unbound session; release returns within `RELEASE_LIMIT_SECONDS` when Fly never confirms or a stop hangs; lock-timeout messages say what is true; a missing `pool_config` row fails allocation and registration closed. Unit: resolve takes no lock for an unexpired session, warm-up recounts before each claim, `fly_phase` goes through `claim_window` and keeps the call's own error types; the proxy's Go test covers a 503 `session_busy` not being cached.
- **Phased flows, fixup 2** (same file) — a failed allocation whose session row stays held past the clean-up's retries answers 502 saying the session could not be ended and when it expires, and logs both IDs; freed between attempts, the clean-up ends the session and stops the machine; a non-lock error in the clean-up is not retried and is reported as it is; a phase 3 slowed by `pg_sleep` is cut off at the release limit, leaving the row `cold` or `stopping`, no connection checked out and no transaction left open; a takeover while the uncordon is in flight, or during the last metadata write, answers 502 and sends nothing to the replacement session's machine; with the `pool_config` row missing the replenisher sends no create; the sweep skips a held session row without delaying the pass and ends it on the next one. Unit: a metadata write refused only because the assignment's window ran out still answers the session.
- **Phased flows, fixup 3** (same file and `test_phased_units.py`) — the final assignment check is bounded behind an `ACCESS EXCLUSIVE` lock on `machines`, retries a cancelled statement, and hands the session out (with a warning) when the claim cannot be read; `claim_status` answers holds / lost / unknown, never lost for an unreadable row; a phase 3 cut off or failed is reported as unconfirmed, not stopping (failed-allocation 502 and admin stop).
- **A takeover the re-check read is kept** (`test_phased_units.py`) — when the re-check before a Fly call reads the row and finds another state or generation, that is remembered for the flow (`phases.seen_lost`): registration fails the allocation as taken over even if every later diagnostic read fails, where it used to fall back to "unknown" and hand the session out. A claim that merely ran out of time is not remembered as lost, and only the most recent few are kept. The takeover is recorded as soon as it is read, so a connection that drops before the read's transaction is ended cannot erase it, and `claim_status` likewise keeps an answer it has already read.
- **Worker lease** (`tests/pg/test_leadership.py`) — of concurrent contenders exactly one leads; a holder that stops renewing is taken over after expiry and not before; a slow renewal shortens the local deadline and a failed one (error, lock wait, application deadline) leaves it unchanged; a holder that stalls part-way through any worker path makes no further Fly call; a stale holder shutting down leaves the new holder's lease; a clean stop hands over within a renewal interval; API requests on an instance that does not lead behave as usual; of two processes' loops against one database only the leader's work, and the other takes over when it stops.
- **Lease review findings** (`tests/pg/test_leadership_fixup.py`) — the reviewer's schedule (count, lapse, another process fills the pool, reacquire, resume) creates nothing more; with commits landing unconfirmed the other process takes over within about a lease length and an interval; a connection that stops answering (through a relay) does not hold an attempt, a cancellation or shutdown past its bound; the server ends a lease transaction left idle; an attempt in progress cannot retake a released lease.
- **Bounded dispose** (`tests/pg/test_dispose_bound.py`, and the lease fixup file) — connections that never see the server close (through a relay) are terminated at the bound, by `dispose_within` and by the `pg_engine` fixture's teardown; a cancellation or `stop()` while a lease session's close waits on an unanswered rollback gives the connection up.
- **Readiness** (`tests/pg/test_ready.py`) — `/ready` on a real database; a query past the 1-second statement timeout cancelled by the server (503 in about a second); the 2-second deadline ending a check first, with the server-side query stopped and the pool usable afterwards; a server that stops answering, or never completes the handshake (through a relay), answered 503 at the deadline; the admin's view of a real lease row (`expires_at` in UTC); a lease read behind an `ACCESS EXCLUSIVE` lock bounded by the lock timeout without changing the status.
- `make test-pg` starts the Compose database, creates `fleet_test` in it if missing and runs the tier.

#### CI
`.github/workflows/ci.yml` runs on pull requests and on pushes to `main`: the backend unit suite, the migrations from an empty database followed by `alembic check` (a model change without a migration fails the build), and the Postgres tier (against a `postgres:16` service container), `go vet` and `go test -race` for the proxy, `npm ci` and `npm run build` for the frontend, and a build of both images from the checkout (no push). The image checks run each image as built: both must run as a non-root user, the control-plane image's release command and server must refuse to start without `DATABASE_URL` (one line naming it), the image must hold exactly the runtime lock and no test package, its release command must create the schema on a throwaway Postgres, and the server must then serve the dashboard from that database. Deploys stay manual.

#### Integration Tests (4 tests — real Fly.io deployments)
These tests create **real Fly machines**, deploy the Steel Browser image, and exercise the full lifecycle against the live Fly.io Machines API. They require `FLY_API_TOKEN` and cost ~$0.001 per run. They run only with `make test-integration` (or `pytest -m integration`).

- [x] **Create and destroy** (`test_create_and_destroy`) — Creates a machine and immediately force-destroys it. Verifies the machine is gone (404 or state=destroyed). Never starts the machine, so it's nearly free.
- [x] **Full machine lifecycle** (`test_fly_machine_lifecycle`) — Create → wait for auto-start → verify state=started → stop (with 10s kill grace) → start from cold → verify restarted → stop again → destroy. Tests the complete hot/cold cycle.
- [x] **Steel Browser health check** (`test_steel_health_check`) — Create → wait for auto-start → poll `/v1/health` via proxy domain until 200 → destroy. Validates that Steel Browser boots and becomes healthy.
- [x] **Full session lifecycle** (`test_full_session_lifecycle`) — End-to-end: create machine → record in DB → wait for start + health → create Steel Browser session (with retry on transient errors) → verify websocket URL → register proxy (uncordon + metadata) → verify session retrievable → delete session → unregister proxy → stop → destroy. Exercises every service layer against real infrastructure.

---

## What Is Left To Do

### High Priority — Required for Production

- [x] **Successful Fly.io deployment** — Deployed to Fly on 13 December 2026 and verified end to end on the live apps (hot and cold-start sessions, release, TTL expiry, pool pause and resume, two control planes with the worker lease, failover, ten sessions at once).
- [x] **Steel Browser image on Fly** — Production runs the public image `ghcr.io/steel-dev/steel-browser-api`, pinned by digest in the `BROWSER_IMAGE` secret (see [Browser image](#browser-image)).
- [x] **Database migrations (Alembic)** — Baseline revision plus migration runner that adopts a database created by the old `create_all` startup. See [Migrations](#migrations).
- [x] **~~End-to-end testing with real Fly Machines~~** — 4 integration tests validate the full flow (create machine → start → health check → Steel session → proxy → release → stop → destroy) against the real Fly Machines API. Run with `pytest -m integration -v`.
- [x] **Browser app setup** — The `fleet-browsers` Fly app exists and holds the pool.

### Medium Priority — Production Hardening

- [ ] **Second proxy machine** — `fleet-proxy` runs on one machine, so its deploy, restart or crash closes every open session connection at once. Sessions themselves survive and clients can reconnect. The proxy resolves every session through the control plane, so more machines can run side by side; a connection would then drop only when its own machine restarts. See [Known limits](docs/runbook.md#known-limits) in the runbook.
- [ ] **Structured logging / observability** — No structured logging or request tracing. Add request ID tracking, structured JSON logs, and consider Fly.io log shipping.
- [ ] **Graceful degradation** — When no machines are available, the API returns a generic 503. Add queue-based waiting or better error messages with ETA.
- [ ] **Multi-region routing** — The architecture supports multi-region but session creation doesn't intelligently route to the nearest region. Add geo-aware machine selection.
- [ ] **Pool config admin UI** — The `pool_config` table exists and the backend reads from it, but the dashboard has no UI to edit pool settings (desired size, warm min, burst size, region, image).
- [ ] **Webhook notifications** — No webhook/callback support when sessions start, expire, or encounter errors. Consumers must poll.

### Low Priority — Nice to Have

- [x] **Alembic in deploy pipeline** — `release_command = "python -m app.db.migrate"` in `fly.toml`.
- [ ] **Frontend error boundaries** — Unhandled React errors crash the whole dashboard.
- [ ] **Machine detail page** — Click a machine to see state transition history, session history, and live Fly API state.
- [ ] **Session viewer embedding** — Embed the Steel Browser `viewer_url` in an iframe for live session viewing in the dashboard.
- [ ] **Cost alerting** — Configurable alerts when daily/monthly costs exceed thresholds.
- [ ] **API key management UI** — API keys are env-var only. Add admin UI for creating/revoking keys with usage tracking.
- [ ] **CI/CD pipeline** — No GitHub Actions. Should add: lint, test, build frontend, deploy to Fly.
