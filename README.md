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
  - [Pool Strategy](#pool-strategy)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [API Reference](#api-reference)
  - [Public API (API Key Auth)](#public-api-api-key-auth)
  - [Admin UI API (Admin Token Auth)](#admin-ui-api-admin-token-auth)
- [Database Schema](#database-schema)
- [Configuration](#configuration)
- [Deployment](#deployment)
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

**Two Fly.io apps:**
1. **`fleet2-control`** — The control plane (FastAPI + React dashboard). Always running.
2. **`fleet-browsers`** — The browser machines app. Machines are created/managed via API, not `fly deploy`.

---

## System Design

### Machine Lifecycle

Machines transition through these states, tracked in both PostgreSQL (source of truth) and Fly Machine metadata:

```
                    ┌──────────────┐
                    │   created    │  (Fly API returns new machine)
                    └──────┬───────┘
                           │ stop immediately
                           ▼
              ┌──────────────────────┐
         ┌────│        cold          │◄──────────────────┐
         │    │   (stopped, ~free)   │                   │
         │    └──────────┬───────────┘                   │
         │               │ start (sub-second)            │ stop
         │               ▼                               │
         │    ┌──────────────────────┐                   │
         │    │      starting        │                   │
         │    │   (transitional)     │                   │
         │    └──────────┬───────────┘                   │
         │               │ wait_for_state("started")     │
         │               ▼                               │
         │    ┌──────────────────────┐                   │
         │    │        hot           │───────────────────┘
         │    │  (running, ready)    │       (no sessions needed)
         │    └──────────┬───────────┘
         │               │ claim (FOR UPDATE SKIP LOCKED)
         │               ▼
         │    ┌──────────────────────┐
         │    │      assigned        │
         │    │  (session active)    │
         │    └──────────┬───────────┘
         │               │ session ends / TTL expires
         │               ▼
         │    ┌──────────────────────┐
         │    │      stopping        │──────────► cold (reuse)
         │    └──────────────────────┘
         │
         │  (scale-down or failure)
         ▼
┌──────────────────────┐         ┌──────────────────────┐
│    destroy_queue      │────────►│     destroyed         │
│                       │  API    │   (soft-deleted)      │
└──────────────────────┘ DELETE  └──────────────────────┘
```

### Session Flow

1. **Consumer** calls `POST /sessions` with an API key
2. **Pool Manager** atomically claims a `hot` machine (or starts a `cold` one)
3. **Session Service** creates a Steel Browser session on the machine (`POST http://{ip}:3000/v1/sessions`)
4. **Proxy Service** uncordons the machine (allows Fly Proxy traffic routing)
5. **Response** returns `session_id`, `websocket_url`, `viewer_url`, `proxy_url`
6. Consumer connects via WebSocket/CDP to the browser
7. Session expires (TTL) or consumer calls `DELETE /sessions/{id}`
8. Machine is stopped and returned to the cold pool for reuse

### Background Workers

| Worker | Interval | Responsibility |
|--------|----------|---------------|
| **replenisher** | 10s | Maintains pool size. Creates new machines if total < `desired_pool_size`. Starts cold machines if hot count < `warm_pool_min`. Respects Fly rate limits (1 mutation/s). |
| **ttl_enforcer** | 5s | Finds sessions past their `expires_at` and releases them (stops machine, cordons, updates DB). |
| **destroy_processor** | 1s | Pops machines from `destroy_queue`, calls Fly DELETE API, calculates cost, marks as `destroyed`. |
| **dead_watcher** | 15s | Polls Fly Machines API to detect state drift. Handles: machines missing from Fly (mark destroyed), assigned machines unexpectedly stopped (mark session as lost), health check failures (queue for destruction). |

### Pool Strategy

Unlike traditional cloud VMs where idle instances cost full price, Fly.io stopped machines cost nearly nothing (~$0.15/GB/month for rootfs storage). This enables an efficient two-tier pool:

- **Hot tier** — `warm_pool_min` machines kept running for instant assignment (< 100ms claim)
- **Cold tier** — Remaining machines kept stopped, ready to start in sub-seconds (~1-3s)
- **Reuse** — After a session ends, machines are stopped (not destroyed) and returned to the cold pool
- **Scale** — The replenisher only creates/destroys machines when the total pool size needs adjustment

**Cost model:** `shared-cpu-2x` (2 shared vCPUs, 2GB RAM) = ~$0.0092/hr running, ~$0.15/GB/month stopped.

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
│   │   ├── auth/
│   │   │   └── dependencies.py   # API key + admin token verification
│   │   ├── routers/
│   │   │   ├── sessions.py       # Public session CRUD (API key auth)
│   │   │   ├── pool.py           # Pool status endpoint (API key auth)
│   │   │   ├── ui.py             # Admin dashboard API (admin token auth)
│   │   │   └── analytics.py      # Cost + session analytics (admin token auth)
│   │   ├── services/
│   │   │   ├── machine_service.py  # Fly Machines API client
│   │   │   ├── pool_manager.py     # Core: session claiming, machine lifecycle
│   │   │   ├── session_service.py  # Steel Browser session management
│   │   │   └── proxy_service.py    # Fly Proxy cordon/uncordon
│   │   ├── workers/
│   │   │   ├── replenisher.py      # Pool size maintenance (10s)
│   │   │   ├── ttl_enforcer.py     # Session expiry enforcement (5s)
│   │   │   ├── destroy_processor.py # Machine destruction queue (1s)
│   │   │   └── dead_watcher.py     # Dead machine detection (15s)
│   │   ├── db/
│   │   │   ├── engine.py          # SQLAlchemy async engine + session factory
│   │   │   ├── models.py          # ORM models (7 tables)
│   │   │   └── operations.py      # All DB queries and mutations
│   │   └── models/
│   │       └── api.py             # Pydantic request/response models
│   ├── tests/
│   │   ├── conftest.py            # Fixtures (in-memory SQLite, mocks)
│   │   ├── test_operations.py     # DB operation tests
│   │   ├── test_pool_manager.py   # Pool manager logic tests
│   │   ├── test_api.py            # API endpoint tests
│   │   └── test_machine_service.py # Machine service tests
│   ├── Dockerfile                 # Production container
│   └── requirements.txt           # Python dependencies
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
│   └── dist/                      # Pre-built production bundle
├── fly.toml                       # Fly.io deployment config
├── Makefile                       # Dev/test/build shortcuts
├── .dockerignore
└── README.md                      # This file
```

---

## API Reference

### Public API (API Key Auth)

All public endpoints require `Authorization: Bearer <API_KEY>` header.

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
  "id": "sess_a1b2c3d4e5f6",
  "status": "live",
  "machine_id": "d8901234abcd",
  "websocket_url": "ws://...",
  "viewer_url": "http://...",
  "proxy_url": "https://fleet-browsers.fly.dev",
  "ttl": 600,
  "created_at": "2026-02-22T10:00:00Z",
  "expires_at": "2026-02-22T10:10:00Z"
}
```

#### Release Session
```
DELETE /sessions/{session_id}
Authorization: Bearer <API_KEY>

Response 200: { "status": "released" }
```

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
  "paused": false
}
```

### Admin UI API (Admin Token Auth)

All admin endpoints require `Authorization: Bearer <ADMIN_TOKEN>`.

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/ui/dashboard` | Pool status + session counts + avg boot time |
| GET | `/api/ui/machines` | List all machines (filter: `?pool=hot`) |
| GET | `/api/ui/machines/{id}` | Machine detail |
| POST | `/api/ui/machines/{id}/stop` | Force stop a machine |
| POST | `/api/ui/machines/{id}/start` | Force start a machine |
| DELETE | `/api/ui/machines/{id}` | Queue machine for destruction |
| GET | `/api/ui/sessions` | List sessions (filter: `?status=live`) |
| POST | `/api/ui/sessions/create` | Admin-create a session |
| DELETE | `/api/ui/sessions/{id}` | Admin-release a session |
| GET | `/api/ui/metrics` | Boot time metrics |
| GET | `/api/ui/events` | Pool event log |
| POST | `/api/ui/pool/stop` | Pause the pool (replenisher stops) |
| POST | `/api/ui/pool/start` | Resume the pool |
| GET | `/api/ui/analytics/costs` | Cost analytics (`?days=30`) |
| GET | `/api/ui/analytics/sessions` | Session analytics (`?days=30`) |
| GET | `/health` | Health check (no auth) |

---

## Database Schema

7 tables managed by SQLAlchemy ORM (auto-created at startup):

### `machines`
| Column | Type | Description |
|--------|------|-------------|
| id | String(50) PK | Fly Machine ID |
| pool | String(20) | State: `cold`, `starting`, `hot`, `assigned`, `stopping`, `destroy_queue`, `destroyed` |
| fly_app | String(100) | Fly app name |
| region | String(10) | Fly region (e.g., `iad`) |
| size | String(50) | Machine preset (e.g., `shared-cpu-2x`) |
| image | Text | Docker image used |
| ip | String(100) | Private 6PN IPv6 address |
| created_at | DateTime | Creation timestamp |
| destroyed_at | DateTime | Destruction timestamp |
| session_id | String(50) | Currently assigned session |
| cost_cents | Integer | Calculated cost at destruction |

### `sessions`
| Column | Type | Description |
|--------|------|-------------|
| id | String(50) PK | Session ID (`sess_...`) |
| machine_id | String(50) | Assigned machine |
| status | String(20) | `pending`, `live`, `released`, `expired`, `lost` |
| api_key | String(100) | Requesting API key |
| steel_session_id | String(100) | Steel Browser session ID |
| websocket_url | Text | WebSocket connection URL |
| viewer_url | Text | Browser viewer URL |
| proxy_url | Text | Fly Proxy URL |
| ttl | Integer | Session TTL in seconds |
| created_at / started_at / expires_at / released_at | DateTime | Lifecycle timestamps |
| release_reason | String(50) | Why session ended |

### `session_extensions`
Tracks TTL extensions. Fields: `id`, `session_id` (FK), `extended_by`, `old_expires_at`, `new_expires_at`, `created_at`.

### `machine_state_transitions`
Audit log for every machine state change. Fields: `id`, `machine_id` (FK), `from_state`, `to_state`, `reason`, `created_at`.

### `pool_events`
General event log. Fields: `id`, `event_type`, `machine_id`, `session_id`, `details`, `created_at`.

### `boot_time_metrics`
Tracks machine start times. Fields: `id`, `machine_id`, `region`, `start_requested_at`, `started_at`, `health_ok_at`, `total_ms`, `created_at`.

### `pool_config`
Single-row configuration. Fields: `id`, `desired_pool_size`, `warm_pool_min`, `max_burst_size`, `default_region`, `machine_size`, `machine_memory_mb`, `browser_image`, `paused`, `updated_at`.

---

## Configuration

All configuration is via environment variables (set as Fly.io secrets):

### Required
| Variable | Description | Example |
|----------|-------------|---------|
| `DATABASE_URL` | PostgreSQL connection string | `postgresql+asyncpg://...` |
| `FLY_API_TOKEN` | Fly API token for Machines API | `fly_...` |
| `API_KEYS` | Comma-separated consumer API keys | `key1,key2,key3` |
| `ADMIN_TOKEN` | Admin dashboard authentication token | `secret-admin-token` |

### Optional (with defaults)
| Variable | Default | Description |
|----------|---------|-------------|
| `FLY_APP_NAME` | _(set by Fly)_ | Used to detect internal API URL |
| `FLY_BROWSER_APP` | `fleet-browsers` | Fly app name for browser machines |
| `FLY_ORG` | _(empty)_ | Fly organization slug |
| `BROWSER_IMAGE` | `registry.fly.io/fleet/steel-browser:latest` | Docker image for browsers |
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
| `HOURLY_RATE` | `0.0092` | USD/hr for cost calculation |

---

## Deployment

### Prerequisites
- [Fly.io account](https://fly.io)
- `flyctl` CLI installed
- A Steel Browser Docker image pushed to Fly registry

### First-Time Setup

```bash
# 1. Create control plane app
fly launch --name fleet2-control --region iad --no-deploy

# 2. Create browser machines app (empty — machines created via API)
fly apps create fleet-browsers --org <your-org>

# 3. Provision PostgreSQL
fly postgres create --name fleet-db --region iad --vm-size shared-cpu-2x
fly postgres attach fleet-db --app fleet2-control

# 4. Set secrets
fly secrets set --app fleet2-control \
  FLY_API_TOKEN=$(fly tokens create deploy --app fleet-browsers) \
  FLY_BROWSER_APP=fleet-browsers \
  API_KEYS=your-api-key-here \
  ADMIN_TOKEN=your-admin-token \
  BROWSER_IMAGE=registry.fly.io/<org>/steel-browser:latest

# 5. Build frontend and deploy
cd frontend && npm run build && cd ..
fly deploy --app fleet2-control
```

### Subsequent Deploys
```bash
cd frontend && npm run build && cd ..
fly deploy --app fleet2-control
```

### Local Development
```bash
# Backend (requires PostgreSQL)
make dev

# Frontend (Vite dev server with HMR)
make dev-frontend

# Run tests
make test
```

---

## What Has Been Built

### Backend — Complete
- [x] **FastAPI application** with async lifespan management (`main.py`)
- [x] **Pydantic Settings** configuration from environment variables (`config.py`)
- [x] **Authentication layer** — API key verification + admin token verification (`auth/dependencies.py`)
- [x] **Fly Machines API client** — Full CRUD: create, start, stop, destroy, get, list, wait_for_state, set_metadata, cordon, uncordon (`machine_service.py`)
- [x] **Pool Manager** — Atomic machine claiming with `FOR UPDATE SKIP LOCKED`, cold machine fallback start, Steel session creation, proxy registration, session recording (`pool_manager.py`)
- [x] **Session Service** — Steel Browser session create/delete/get via HTTP (`session_service.py`)
- [x] **Proxy Service** — Traffic routing via Fly cordon/uncordon + metadata tagging (`proxy_service.py`)
- [x] **Public API router** — `POST /sessions`, `DELETE /sessions/{id}`, `PATCH /sessions/{id}/extend`, `GET /sessions/{id}` (`routers/sessions.py`)
- [x] **Pool status router** — `GET /pool/status` (`routers/pool.py`)
- [x] **Admin UI router** — Full dashboard API: machines CRUD, sessions CRUD, metrics, events, pool pause/resume (`routers/ui.py`)
- [x] **Analytics router** — Cost analytics and session analytics with daily breakdowns (`routers/analytics.py`)
- [x] **Database layer** — SQLAlchemy 2.0 async ORM with 7 tables, all CRUD operations, atomic claiming (`db/`)
- [x] **Replenisher worker** — Creates machines to maintain desired pool size, starts cold machines to maintain warm pool minimum
- [x] **TTL enforcer worker** — Detects and releases expired sessions
- [x] **Destroy processor worker** — Processes destroy queue, calls Fly API, calculates costs
- [x] **Dead watcher worker** — Polls Fly API to detect state drift, handles missing machines and health check failures
- [x] **Pydantic API models** — Full request/response models for all endpoints
- [x] **Health check endpoint** — `GET /health` (unauthenticated)
- [x] **Static file serving** — SPA served from `/static/` directory with catch-all route
- [x] **CORS middleware** — Configured for all origins

### Frontend — Complete
- [x] **Login gate** — Admin token input with validation against `/api/ui/dashboard` (`Layout.tsx`)
- [x] **Navigation** — Tab-based nav with Dashboard, Machines, Sessions, Metrics, Analytics
- [x] **Dashboard page** — Pool status cards (total, hot, cold, assigned, starting, stopping, destroy queue), active sessions, sessions today, avg boot time, pool pause/resume toggle
- [x] **Machines page** — Machine list table with status badges, start/stop/destroy actions per machine
- [x] **Sessions page** — Session list with status filtering, admin create/delete actions
- [x] **Metrics page** — Boot time metrics table
- [x] **Analytics page** — Cost and session charts using Recharts (daily breakdowns, totals, averages)
- [x] **Reusable components** — `Card`, `StatusBadge`, polling hook
- [x] **API client** — Typed fetch wrapper with Bearer auth from localStorage, auto-logout on 401/403
- [x] **Polling data fetching** — `usePolling` hook with 5-second refresh interval
- [x] **Production build** — Pre-built and bundled in `frontend/dist/`

### Infrastructure — Complete
- [x] **Dockerfile** — Vendored pip packages + pre-built frontend as static files
- [x] **fly.toml** — Control plane deployment config (always-on, health checks, concurrency limits)
- [x] **Makefile** — Dev/test/build/lint shortcuts
- [x] **.dockerignore** — Proper exclusions

### Testing — Complete
- [x] **Test fixtures** — In-memory SQLite, seeded machines/sessions, mocked services (`conftest.py`)
- [x] **DB operation tests** — Machine claiming, session CRUD, pool operations (`test_operations.py`)
- [x] **Pool manager tests** — Session creation flow, release flow, extension (`test_pool_manager.py`)
- [x] **API endpoint tests** — Router-level testing (`test_api.py`)
- [x] **Machine service tests** — Fly API client tests with httpx mocks (`test_machine_service.py`)

---

## What Is Left To Do

### High Priority — Required for Production

- [ ] **Successful Fly.io deployment** — `fly deploy` has been failing due to Depot remote builder connectivity issues. The app needs a clean deploy (try `fly deploy --local-only` or wait for Fly builder infra to stabilize).
- [ ] **Steel Browser image** — A Steel Browser Docker image needs to be built and pushed to the Fly registry (`registry.fly.io/<org>/steel-browser:latest`). This is the actual browser that runs on each machine.
- [ ] **Database migrations (Alembic)** — The `alembic/` directory is referenced but not yet created. Currently tables are auto-created via `Base.metadata.create_all`. For production, set up proper Alembic migrations.
- [ ] **End-to-end testing with real Fly Machines** — All tests use mocks. Need to validate the full flow (create machine -> start -> create Steel session -> assign -> release -> stop) against the real Fly Machines API.
- [ ] **Browser app setup** — The `fleet-browsers` Fly app needs to be created. The Steel Browser image needs to expose a health check at `/health` on port 3000.

### Medium Priority — Production Hardening

- [ ] **Rate limiting** — No rate limiting on public API endpoints. Add per-API-key rate limits to prevent abuse.
- [ ] **Structured logging / observability** — No structured logging or request tracing. Add request ID tracking, structured JSON logs, and consider Fly.io log shipping.
- [ ] **Graceful degradation** — When no machines are available, the API returns a generic 503. Add queue-based waiting or better error messages with ETA.
- [ ] **Multi-region routing** — The architecture supports multi-region but session creation doesn't intelligently route to the nearest region. Add geo-aware machine selection.
- [ ] **Pool config admin UI** — The `pool_config` table exists and the backend reads from it, but the dashboard has no UI to edit pool settings (desired size, warm min, burst size, region, image).
- [ ] **Webhook notifications** — No webhook/callback support when sessions start, expire, or encounter errors. Consumers must poll.
- [ ] **Session-specific proxy URLs** — The `proxy_url` currently returns a generic `fleet-browsers.fly.dev`. For session-specific routing, need machine-specific URLs or Fly Proxy replay headers.

### Low Priority — Nice to Have

- [ ] **Alembic in deploy pipeline** — Add `release_command` in fly.toml or SSH-based migration step.
- [ ] **Frontend error boundaries** — Unhandled React errors crash the whole dashboard.
- [ ] **Machine detail page** — Click a machine to see state transition history, session history, and live Fly API state.
- [ ] **Session viewer embedding** — Embed the Steel Browser `viewer_url` in an iframe for live session viewing in the dashboard.
- [ ] **Cost alerting** — Configurable alerts when daily/monthly costs exceed thresholds.
- [ ] **API key management UI** — API keys are env-var only. Add admin UI for creating/revoking keys with usage tracking.
- [ ] **Docker Compose for local dev** — No `docker-compose.yml` for local PostgreSQL + backend + frontend.
- [ ] **CI/CD pipeline** — No GitHub Actions. Should add: lint, test, build frontend, deploy to Fly.
- [ ] **`.env.example`** — No example environment file for local development reference.
