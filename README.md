# CLAUDE.md — Fleet on Fly.io

## Project Overview

Fleet is a managed pool of on-demand Steel Browser (headless Chromium) instances running as Fly.io Machines. It consists of a FastAPI control plane, a React dashboard, and relies on Fly.io's native health checks and machine lifecycle management instead of a custom heartbeat agent.

The control plane orchestrates browser machine creation, session assignment, TTL enforcement, and destruction via the Fly Machines REST API.

## Architecture

```
backend/          FastAPI control plane (Python 3.11+)
  app/
    routers/      API endpoints (sessions, pool, ui, analytics)
    services/     Business logic (pool_manager, session, machine, proxy)
    workers/      Background async tasks (ttl_enforcer, replenisher, destroy_processor, dead_watcher)
    models/       Pydantic models (api, session, machine)
    db/           PostgreSQL database layer (engine, models, operations, queries)
    auth/         API key + admin token auth
    config.py     Pydantic Settings (reads env / Fly secrets)
    main.py       App entrypoint + lifespan
  alembic/        Database migrations
  tests/          pytest test suite
frontend/         React + TypeScript dashboard (Vite)
  src/
    pages/        Route components (Dashboard, Machines, Sessions, Metrics, Analytics)
    components/   Reusable UI components
    hooks/        Custom React hooks (polling-based data fetching)
    lib/          API client, utilities
scripts/          Deployment and infrastructure setup
```

**No `agent/` directory.** Fly.io provides native health checks and machine state queries — there is no heartbeat agent deployed to browser machines.

## Key Differences from DigitalOcean Version

| Concern | DO Version | Fly.io Version |
|---------|-----------|----------------|
| VM provisioning | DO API (droplets from snapshot) | Fly Machines API (Docker images) |
| Boot time | 60-90 seconds | Sub-second to a few seconds |
| Health monitoring | Custom heartbeat agent on each droplet | Fly native HTTP/TCP health checks + Machines API state polling |
| Networking | VPC + public IPs + Caddy proxy | 6PN private mesh + Fly Proxy (built-in) |
| Proxy/routing | Caddy with dynamic admin API | Fly Proxy handles TLS + routing natively |
| Cost model | Per-minute (~$0.0298/min for 2GB) | Per-second (~$0.0092/hr for shared-cpu-2x) |
| Stopped VMs | Still billed | ~$0.15/GB/month (rootfs only) |
| Multi-region | Single region | 18 regions, trivial to distribute |
| Pool warm strategy | Keep droplets running | Keep machines stopped; sub-second start |

## Fly.io Machines API

The control plane manages browser instances via the Fly Machines REST API.

### Base URLs

- **From outside Fly network:** `https://api.machines.dev/v1`
- **From within Fly network (preferred):** `http://_api.internal:4280/v1`

### Authentication

```
Authorization: Bearer <FLY_API_TOKEN>
```

Use `fly tokens create` or access the machine token at `/.fly/api_token` from within a Fly machine.

### Core Endpoints Used

| Operation | Method | Path |
|-----------|--------|------|
| List machines | GET | `/apps/{app}/machines` |
| Create machine | POST | `/apps/{app}/machines` |
| Get machine | GET | `/apps/{app}/machines/{id}` |
| Start machine | POST | `/apps/{app}/machines/{id}/start` |
| Stop machine | POST | `/apps/{app}/machines/{id}/stop` |
| Delete machine | DELETE | `/apps/{app}/machines/{id}` |
| Wait for state | GET | `/apps/{app}/machines/{id}/wait?state=started` |
| Set metadata | POST | `/apps/{app}/machines/{id}/metadata/{key}` |
| Cordon (stop routing) | POST | `/apps/{app}/machines/{id}/cordon` |
| Uncordon | POST | `/apps/{app}/machines/{id}/uncordon` |

### Rate Limits

- **Mutating ops** (create, start, stop, delete): 1 req/s with burst to 3
- **Read ops** (get machine): 5 req/s with burst to 10
- Plan around these limits in the replenisher and destroy processor workers

### Machine Creation Payload

```json
{
  "name": "browser-{short_id}",
  "region": "iad",
  "config": {
    "image": "registry.fly.io/{org}/steel-browser:latest",
    "auto_destroy": false,
    "restart": { "policy": "no" },
    "guest": {
      "cpu_kind": "shared",
      "cpus": 2,
      "memory_mb": 2048
    },
    "services": [{
      "ports": [
        { "port": 443, "handlers": ["tls", "http"] },
        { "port": 80, "handlers": ["http"] }
      ],
      "protocol": "tcp",
      "internal_port": 3000
    }],
    "checks": {
      "steel_health": {
        "type": "http",
        "port": 3000,
        "method": "GET",
        "path": "/health",
        "interval": "10s",
        "timeout": "5s",
        "grace_period": "15s"
      }
    }
  }
}
```

### Machine Metadata for State Tracking

Use the metadata API to tag machines with pool/session state:

```
POST /apps/{app}/machines/{id}/metadata/pool       → {"value": "hot"}
POST /apps/{app}/machines/{id}/metadata/session_id  → {"value": "sess_abc123"}
POST /apps/{app}/machines/{id}/metadata/assigned_at → {"value": "2026-02-20T15:30:00Z"}
```

This supplements the PostgreSQL state (not replaces it). The DB remains the source of truth.

## Architecture Decisions

### No Heartbeat Agent

Fly.io replaces the custom heartbeat agent with:

1. **Native health checks** — Configured per-machine in the `checks` block. Fly Proxy routes traffic away from unhealthy machines automatically.
2. **Machine state API** — The `GET /machines/{id}` endpoint returns machine state (`created`, `started`, `stopped`, `stopping`, `destroyed`). The dead_watcher polls this instead of relying on heartbeat timestamps.
3. **Machine events** — Track lifecycle events via the API.

**Important caveat:** Fly health checks do NOT auto-restart or auto-destroy failed machines. The `dead_watcher` worker must still poll for unhealthy/stopped machines and handle cleanup.

### No Caddy Proxy

Fly Proxy handles TLS termination and routing natively:

- Each browser machine app gets a `{app-name}.fly.dev` domain
- For session-specific routing, use **machine cordon/uncordon** to control traffic
- Alternatively, the control plane can return the machine's direct `.internal` address for private access
- For custom domains, use `fly certs add` to configure TLS

The `proxy_service.py` is replaced by a simpler service that:
- Uses `cordon` to prevent unassigned machines from receiving external traffic
- Uses `uncordon` when assigning a machine to a session
- Returns the machine's Fly Proxy URL or direct IP to the client

### Pool Strategy: Stopped Machines

Unlike DigitalOcean where idle droplets cost full price, Fly.io stopped machines cost nearly nothing (~$0.15/GB/month for rootfs). This enables a different pool strategy:

1. **Pre-create pool** — Create N machines with browser image, then stop them immediately
2. **Hot pool** — Keep `warm_pool_min` machines running (started) for instant assignment
3. **Cold pool** — Remaining machines stay stopped, ready to start in sub-seconds
4. **Assignment** — Claim a running machine; if none available, start a stopped one (sub-second)
5. **Release** — Stop the machine (don't destroy). Re-add to cold pool for reuse.
6. **Destroy** — Only destroy machines when scaling down the total pool size

This means:
- The `replenisher` creates new machines only when total pool < desired size
- The `destroy_processor` stops machines after session release (not destroys)
- Actual destruction is a separate scale-down operation
- Machine images are updated by creating new machines with the latest image

### Pool States (Simplified)

```
created → stopped (cold) → started (hot) → assigned → stopping → stopped (cold)
                                                ↓
                                          destroy_queue → destroyed
```

States in the database `machine` table:
- `cold` — Machine exists but is stopped, ready to start
- `starting` — Machine is being started (transitional)
- `hot` — Machine is running and available for assignment
- `assigned` — Machine is running with an active session
- `stopping` — Machine is being stopped after session release
- `destroy_queue` — Queued for deletion
- `destroyed` — Soft-deleted in DB

### Cost Calculation

Fly.io bills per second. For a `shared-cpu-2x` (2 shared CPUs, 2GB RAM):

```python
HOURLY_RATE = 0.0092  # USD per hour for shared-cpu-2x
cost_cents = ceil(seconds_alive * (HOURLY_RATE / 3600) * 100)
```

Stopped machines: `$0.15/GB/month` for rootfs only — negligible for pool sizing.

## Tech Stack

- **Backend:** Python 3.11+, FastAPI, uvicorn, SQLAlchemy 2.0 (async), asyncpg, Alembic, httpx, pydantic-settings
- **Frontend:** TypeScript 5.7, React 18, Vite 6, Tailwind CSS 4, Recharts, React Router 7
- **Data store:** PostgreSQL 16 (Fly Managed Postgres or self-hosted on Fly)
- **Infra:** Docker, Fly.io (Machines API), Fly Proxy
- **No external dependencies:** No Redis, no Caddy, no heartbeat agent

## Project Structure Details

### Backend Services

#### `machine_service.py` (replaces `droplet_service.py`)

Wraps the Fly Machines REST API via httpx:

```python
class MachineService:
    """Manages Fly.io machine lifecycle via Machines API."""

    async def create_machine(self, region: str, image: str, ...) -> Machine
    async def start_machine(self, machine_id: str) -> None
    async def stop_machine(self, machine_id: str) -> None
    async def destroy_machine(self, machine_id: str) -> None
    async def get_machine(self, machine_id: str) -> MachineState
    async def list_machines(self) -> list[MachineState]
    async def wait_for_state(self, machine_id: str, state: str, timeout: int) -> bool
    async def set_metadata(self, machine_id: str, key: str, value: str) -> None
    async def cordon(self, machine_id: str) -> None
    async def uncordon(self, machine_id: str) -> None
```

Use `http://_api.internal:4280/v1` when running on Fly (check `FLY_APP_NAME` env var), otherwise `https://api.machines.dev/v1`.

#### `pool_manager.py`

Core session claim logic:

1. Attempt to atomically claim a `hot` machine from the DB (`FOR UPDATE SKIP LOCKED`)
2. If no hot machines, attempt to start a `cold` machine (sub-second)
3. Verify machine is running via `wait_for_state(state="started")`
4. Create Steel Browser session on the machine (`POST http://{machine_ip}:3000/v1/sessions`)
5. Uncordon the machine (allow traffic routing)
6. Record session in DB, return connection URLs

#### `session_service.py`

Same as DO version:
- `create_steel_session()` — HTTP POST to machine's Steel API
- `delete_steel_session()` — HTTP DELETE to release
- `release_session()` — Stop (not destroy) the machine, mark session released, cordon machine
- `extend_session()` — Extend TTL within max bounds

#### `proxy_service.py` (simplified)

No Caddy integration. Instead:
- `register_session()` — Uncordon machine, set session metadata
- `unregister_session()` — Cordon machine, clear session metadata
- Return Fly Proxy URL or internal address for the machine

### Background Workers

#### `ttl_enforcer.py` (5s interval)
Same as DO version. Finds expired sessions, releases them.

#### `replenisher.py` (10s interval)
Maintains pool size:
- Count total machines (hot + cold + assigned)
- If below `desired_pool_size`, create new machines (stopped)
- Count hot machines; if below `warm_pool_min`, start cold machines
- Respects rate limits (1 create/s) and burst limits

#### `destroy_processor.py` (1s interval)
Processes destroy queue:
- Pop machine from `destroy_queue` atomically
- Call Fly API to delete machine
- Mark as destroyed in DB

#### `dead_watcher.py` (15s interval)
Replaces heartbeat-based dead detection:
- List all machines via Fly API
- Compare states: if a machine is `stopped` unexpectedly (was `assigned`), mark session as "lost"
- If a machine fails health checks repeatedly, queue for destruction
- Poll `GET /machines/{id}` for each active machine to check health status

**No orphan_reaper needed** — The Fly Machines API is the source of truth for what machines exist. A simpler reconciliation job can compare DB state with API state periodically.

### Database

Same PostgreSQL schema with terminology changes:

- Table `machines` (was `droplets`)
  - `id` — Fly machine ID (string)
  - `pool` — `cold`, `starting`, `hot`, `assigned`, `stopping`, `destroy_queue`, `destroyed`
  - `fly_app` — Fly app name for this machine
  - `region` — Fly region code (e.g., `iad`, `fra`, `nrt`)
  - `size` — Machine size preset (e.g., `shared-cpu-2x`)
  - `image` — Docker image used
  - `ip` — Private 6PN IPv6 address
  - `created_at`, `destroyed_at`
  - `session_id` — FK to current session
  - `cost_cents` — Calculated on destruction
  - No `last_heartbeat_at`, no `boot_token`, no `cpu_percent`, no `memory_used_mb`
  - No `pending_command` (use machine stop/start API directly)

- Table `sessions` — Same as DO version
- Table `session_extensions` — Same
- Table `machine_state_transitions` (was `droplet_state_transitions`) — Same pattern
- Table `pool_events` — Same
- Table `boot_time_metrics` — Same (track time from start API call to health check passing)
- Table `pool_config` — Same (single-row config)

### API Routes

```
POST   /sessions                    — Create session (API key auth)
DELETE /sessions/{id}               — Release session
PATCH  /sessions/{id}/extend        — Extend TTL
GET    /sessions/{id}               — Get session

GET    /pool/status                 — Pool counts (API key auth)

GET    /api/ui/dashboard            — Pool status + health (admin auth)
GET    /api/ui/machines             — List machines
GET    /api/ui/machines/{id}        — Machine details
GET    /api/ui/sessions             — List sessions
GET    /api/ui/metrics              — Boot times, costs
GET    /api/ui/events               — Event log
POST   /api/ui/machines/{id}/stop   — Force stop machine
POST   /api/ui/machines/{id}/start  — Force start machine
DELETE /api/ui/machines/{id}        — Destroy machine
POST   /api/ui/sessions/create      — Admin session create
DELETE /api/ui/sessions/{id}        — Admin session delete
POST   /api/ui/pool/stop            — Pause pool
POST   /api/ui/pool/start           — Resume pool
GET    /api/ui/analytics/costs      — Cost analytics
GET    /api/ui/analytics/sessions   — Session analytics
```

**No `/internal/heartbeat` endpoint.** Health monitoring is done via Fly API polling.

## Configuration

### Environment Variables (via `fly secrets set`)

```bash
# Fly.io
FLY_API_TOKEN=         # Fly API token for Machines API
FLY_APP_NAME=          # Fly app name for browser machines (e.g., "fleet-browsers")
FLY_ORG=               # Fly organization slug
BROWSER_IMAGE=         # Docker image for Steel Browser (e.g., "registry.fly.io/org/steel-browser:latest")

# Database
DATABASE_URL=          # PostgreSQL connection string (from Fly Managed Postgres)

# Pool
WARM_POOL_MIN=5        # Machines kept running (hot) at all times
DESIRED_POOL_SIZE=20   # Total machines (hot + cold) to maintain
MAX_BURST_SIZE=5       # Max machines to create in one replenisher cycle
MACHINE_SIZE=shared-cpu-2x  # Fly machine size preset
MACHINE_MEMORY_MB=2048
DEFAULT_REGION=iad     # Default Fly region

# Sessions
DEFAULT_SESSION_TTL=600     # 10 minutes
MAX_SESSION_TTL=3600        # 1 hour
STEEL_PORT=3000             # Port Steel Browser listens on

# Auth
API_KEYS=                   # Comma-separated API keys
ADMIN_TOKEN=                # Admin dashboard token

# App
API_PORT=8080
```

### `fly.toml` for Control Plane

```toml
app = "fleet-control"
primary_region = "iad"

[build]

[http_service]
  internal_port = 8080
  force_https = true
  auto_stop_machines = "off"      # Control plane must always run
  auto_start_machines = true
  min_machines_running = 1

  [http_service.concurrency]
    type = "requests"
    soft_limit = 200
    hard_limit = 250

  [[http_service.checks]]
    interval = "15s"
    timeout = "5s"
    grace_period = "10s"
    method = "GET"
    path = "/health"

[[vm]]
  size = "shared-cpu-2x"
  memory = "1gb"
```

### `fly.toml` for Browser Machines

Browser machines are created via the Machines API (not `fly deploy`), but the app must exist:

```bash
fly apps create fleet-browsers --org your-org
```

The machine config is passed in the API create call, not in a `fly.toml`.

## Deployment

### First-Time Setup

```bash
# Install flyctl
curl -L https://fly.io/install.sh | sh

# Login
fly auth login

# Create control plane app
fly launch --name fleet-control --region iad --no-deploy

# Create browser machines app (empty, machines created via API)
fly apps create fleet-browsers --org your-org

# Attach Managed Postgres
fly postgres create --name fleet-db --region iad --vm-size shared-cpu-2x
fly postgres attach fleet-db --app fleet-control

# Set secrets
fly secrets set --app fleet-control \
  FLY_API_TOKEN=$(fly tokens create deploy --app fleet-browsers) \
  FLY_APP_NAME=fleet-browsers \
  API_KEYS=your-api-key \
  ADMIN_TOKEN=your-admin-token \
  BROWSER_IMAGE=registry.fly.io/your-org/steel-browser:latest

# Deploy
fly deploy --app fleet-control
```

### Subsequent Deploys

```bash
fly deploy --app fleet-control
```

### Updating Browser Image

Push a new browser image, then the control plane will use it for new machines:

```bash
# Build and push new Steel Browser image
fly deploy --app fleet-browsers --image your-steel-browser:v2 --strategy immediate
# Or just update the BROWSER_IMAGE secret on the control plane
fly secrets set --app fleet-control BROWSER_IMAGE=registry.fly.io/your-org/steel-browser:v2
```

Old machines continue running their current image until stopped/destroyed. New machines get the latest image.

## Common Commands

```bash
# Run backend tests
make test

# Lint backend
make lint

# Start backend dev server (requires PostgreSQL)
make dev

# Start frontend dev server
make dev-frontend

# Build frontend for production
make build-frontend

# Deploy to Fly.io
fly deploy --app fleet-control

# View logs
fly logs --app fleet-control

# SSH into control plane
fly ssh console --app fleet-control

# Open Fly dashboard
fly dashboard --app fleet-control

# Check machine states
fly machines list --app fleet-browsers

# Database console
fly postgres connect --app fleet-db

# Run migrations (via SSH or deploy hook)
fly ssh console --app fleet-control -C "cd /app && alembic upgrade head"
```

## Testing

- Framework: pytest with pytest-asyncio
- Test DB: In-memory SQLite via aiosqlite (no external services)
- Mock the Fly Machines API with httpx mock responses
- Tests in `backend/tests/`
- Fixtures in `backend/tests/conftest.py`
- Run: `make test`

## Key Conventions

- All backend I/O is async (SQLAlchemy async, httpx.AsyncClient)
- FastAPI dependency injection via `Depends()` for DB sessions and HTTP clients
- Machine states: `cold` -> `starting` -> `hot` -> `assigned` -> `stopping` -> `cold` (or `destroy_queue` -> `destroyed`)
- Every state transition is recorded in `machine_state_transitions` table
- Frontend uses polling hooks (5s intervals) for real-time updates
- API auth: Bearer token in `Authorization` header
- Use `http://_api.internal:4280` for Machines API calls when running on Fly
- Do not build a custom heartbeat agent — rely on Fly health checks and API state
- Machines are stopped and reused, not destroyed after each session (cost optimization)
- Atomic machine claiming uses `FOR UPDATE SKIP LOCKED` for concurrency safety
