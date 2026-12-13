# Runbook: deploy and operate Fleet on Fly

How to deploy `main`, check it, run the pool, roll back, and read what goes wrong. Every command and number here was run or measured on the live apps on 13 December 2026, except where a step says it was not. The README describes how the system works; this page is what to do.

- [The apps](#the-apps)
- [Helpers: secrets stay on the machines](#helpers-secrets-stay-on-the-machines)
- [Deploy](#deploy)
- [Verify after a deploy](#verify-after-a-deploy)
- [Pool operations](#pool-operations)
- [Roll back](#roll-back)
- [What normal looks like](#what-normal-looks-like)
- [When something is wrong](#when-something-is-wrong)
- [Backup and restore](#backup-and-restore)
- [Known limits](#known-limits)
- [What the real deploy taught about Steel and Fly](#what-the-real-deploy-taught-about-steel-and-fly)

## The apps

All in one Fly region (`iad`).

| App | Role | Machines |
| --- | --- | --- |
| `fleet-control` | API, dashboard, background workers. `https://fleet-control.fly.dev` | Two. Both serve the API; the one holding the worker lease runs the workers. |
| `fleet-proxy` | Routes `https://{session_id}.vibesite.app` to the session's machine. Holds the wildcard certificate. | One. |
| `fleet-browsers` | The pool: Steel browser machines, created and destroyed by the control plane. Never deployed by hand. | `desired_pool_size` of them, `warm_pool_min` started. |
| `fleet-control-db` | Postgres (Fly Postgres, unmanaged), database `fleet_control`. | One, with a volume. |

To see what runs now:

```sh
fly releases -a fleet-control --image | head -3      # the image and when it was released
fly machines list -a fleet-control
fly machines list -a fleet-browsers
```

Pool size and the warm minimum live in the `pool_config` row, not in the environment (see [Pool operations](#pool-operations)).

## Helpers: secrets stay on the machines

Nothing here copies an API key, the admin token or the database password to your laptop. Authenticated calls run **inside** a Fly machine, which already has them in its environment. Paste these three functions into the shell you work from (bash or zsh):

```sh
# q "<sql>": run SQL on the database machine
q(){ b=$(printf '%s' "$1" | base64 | tr -d '\n')
  fly ssh console -a fleet-control-db -C "sh -c 'echo $b | base64 -d | PGPASSWORD=\$OPERATOR_PASSWORD psql -h localhost -p 5433 -U postgres -d fleet_control -tA'" 2>&1 | grep -v '^Connecting\|^$'; }

PRE='
import os, json, time, httpx
B="http://localhost:8080"
KEYS=[k.strip() for k in os.environ.get("API_KEYS","").split(",") if k.strip()]
ADMIN=os.environ.get("ADMIN_TOKEN","")
def call(method, path, token=None, **kw):
    h={"Authorization": "Bearer "+token} if token else {}
    t=time.monotonic()
    r=httpx.request(method, B+path, headers=h, timeout=230, **kw)
    try: body=r.json()
    except Exception: body=r.text[:300]
    return r.status_code, body, round(time.monotonic()-t,2)
def show(label, res):
    print(label, "->", res[0], json.dumps(res[1])[:900], "(%ss)" % res[2])
'
# cp "<python>": run Python on a control-plane machine;  cpm <machine-id> "<python>": on that one
cp(){ b=$(printf '%s\n%s' "$PRE" "$1" | base64 | tr -d '\n')
  fly ssh console -a fleet-control -C "sh -c 'echo $b | base64 -d | python -'" 2>&1 | grep -v '^Connecting\|^$'; }
cpm(){ m=$1; b=$(printf '%s\n%s' "$PRE" "$2" | base64 | tr -d '\n')
  fly ssh console -a fleet-control --machine "$m" -C "sh -c 'echo $b | base64 -d | python -'" 2>&1 | grep -v '^Connecting\|^$'; }
```

- The base64 step is there because `fly ssh console -C` strips nested quotes.
- `fly ssh` sometimes answers `tunnel unavailable`. Run the command again. Before you repeat one that **creates** something, check that the first attempt did not.
- Don't print `KEYS` or `ADMIN`, and don't run `printenv` for secrets: what a helper prints lands in your terminal and its scrollback.

## Deploy

Nothing deploys automatically: merging to `main` only runs CI. A deploy is these steps, from a clean checkout of `main`.

1. **CI is green on the commit you deploy**, every job, `E2E` included (about 13 minutes: the end-to-end tests run in four shards; a change to documentation only skips them).

   ```sh
   git switch main && git pull --ff-only && git status --short      # nothing printed
   gh run list --branch main --limit 1                              # completed, success
   ```

2. **Note what runs now**, so a rollback has a target:

   ```sh
   fly releases -a fleet-control --image | head -3
   fly releases -a fleet-proxy   --image | head -3
   ```

3. **Only if the change adds a migration** (a new file under `backend/alembic/versions/`): take a backup first, then run the read-only check with the new image. See [Backup and restore](#backup-and-restore) and [A deploy with a migration](#a-deploy-with-a-migration).

4. **Deploy the control plane** from the repository root. The label makes the image easy to find later.

   ```sh
   fly deploy -a fleet-control --strategy rolling --image-label "main-$(git rev-parse --short HEAD)"
   ```

   What happens: the release command (`python -m app.db.migrate`) runs in a temporary machine; if it exits non-zero the deploy stops and the running version is untouched. Then the two machines are replaced one at a time. Each lets requests in flight finish for up to 60 seconds, so a deploy that catches a long `DELETE` takes that much longer. The other machine keeps serving, and the worker lease moves over in about 2 seconds. Open session connections are not affected.

5. **Deploy the proxy only if `proxy/` changed.** There is one proxy machine, so its restart closes every open session connection (it drains for 4 seconds). Pick a quiet moment.

   ```sh
   git diff --stat <last proxy commit> HEAD -- proxy/        # empty means: skip this step
   (cd proxy && fly deploy -a fleet-proxy --image-label "main-$(git rev-parse --short HEAD)")
   ```

6. [Verify](#verify-after-a-deploy).

### A deploy with a migration

Build and push the image without releasing it, then run the migration runner's check in a throwaway machine that has the app's secrets. The check runs in a read-only transaction, so the server refuses any write.

```sh
fly deploy -a fleet-control --build-only --push --image-label "main-$(git rev-parse --short HEAD)"
fly machine run "registry.fly.io/fleet-control:main-$(git rev-parse --short HEAD)" \
  --app fleet-control --region iad --rm --restart no --name migrate-check \
  -- python -m app.db.migrate --check
```

| Last line | Meaning |
| --- | --- |
| `check: upgraded` | The database is at an older revision and the deploy will upgrade it. Expected for a migration deploy. Go on. |
| `check: current` | Nothing to migrate. Fine, but then this deploy has no migration. |
| `check: adopted` / `created` | The runner sees an unversioned or empty database. Wrong database: stop. |
| `… (exit 3)` | Schema drift; each line starting with `-` is one difference. Stop and plan the repair; don't improvise it. |
| `… (exit 4)` | The database names a revision this code doesn't know: something newer migrated it. Stop. |
| `… (exit 5)` | A read waited too long for a lock. Run the check again in a minute. |

The README's [Migrations](../README.md#migrations) section describes the runner.

## Verify after a deploy

Judge these once the deploy has settled: one image per app in `fly machines list`, health checks passing.

1. **Both control planes ready, exactly one leading.**

   ```sh
   for m in $(fly machines list -a fleet-control --json | jq -r '.[].id'); do
     cpm "$m" 'r=call("GET","/ready",ADMIN); print(r[0], r[1]["status"], "leading:", r[1]["leading"], r[1]["seconds_since_last_cycle"])'
   done
   q "select split_part(holder,'-',1), expires_at > now() at time zone 'utc' as valid from worker_leases"
   ```

   Expect `200 ready` twice, `leading: True` on one. On the leader all four workers show a small number of seconds; on the other they are `None`. The lease row names the leader's machine ID and is valid.

2. **The pool is at its size.**

   ```sh
   cp 'show("pool", call("GET","/pool/status",KEYS[0]))'
   q "select pool, count(*) from machines where pool <> 'destroyed' group by 1 order by 1"
   ```

   Expect `hot` = the warm minimum and `hot + cold` = the desired size, nothing lingering in `provisioning`, `starting`, `stopping` or `destroy_queue` for more than a couple of minutes.

3. **A session works end to end.** Create one, reach its browser through the proxy from your laptop, release it.

   ```sh
   cp 'r=call("POST","/sessions",KEYS[0],json={"ttl":120}); print(r[0], r[2], "s", r[1].get("id"), r[1].get("code"))'
   SID=<the 32-character id printed>
   curl -s -o /dev/null -w '%{http_code}\n' "https://${SID}.vibesite.app/v1/health"          # 200
   curl -s -o /dev/null -w '%{http_code}\n' "https://${SID}.vibesite.app/v1/sessions/debug"  # 200, the viewer
   cp "show('release', call('DELETE','/sessions/${SID}',KEYS[0]))"                          # released, stop_confirmed: true
   curl -s -o /dev/null -w '%{http_code}\n' "https://${SID}.vibesite.app/v1/health"          # 410
   ```

   For a full check, connect a CDP client to the session's `websocket_url` before releasing it.

4. **The logs are quiet.** The buffer holds about the last 100 lines per machine.

   ```sh
   fly logs -a fleet-control --no-tail | grep -E ' (ERROR|WARNING) ' | tail -20     # nothing repeating
   fly logs -a fleet-proxy   --no-tail | grep -iE 'panic|Backend resolve' | tail
   ```

## Pool operations

| To | Do | Know first |
| --- | --- | --- |
| See the pool | `cp 'show("pool", call("GET","/pool/status",KEYS[0]))'`, or the dashboard at `https://fleet-control.fly.dev` (admin token). | |
| Change its size | `q "update pool_config set desired_pool_size=15, warm_pool_min=5 where id=1 returning desired_pool_size, warm_pool_min"` | The row wins over the `DESIRED_POOL_SIZE` and `WARM_POOL_MIN` secrets, which only seeded it once. The replenisher reads it every 10 seconds. Growing creates machines; **shrinking destroys nothing**: remove surplus machines one by one (next row). |
| Remove one machine | `cp 'show("destroy", call("DELETE","/api/ui/machines/<machine-id>",ADMIN))'` | Queues it for destroy. If it is assigned, its live session is ended. The replenisher replaces it if the pool is then under its size. |
| Pause the pool | `cp 'show("stop", call("POST","/api/ui/pool/stop",ADMIN))'` | **Ends every live session and destroys every browser machine.** New sessions answer `503 pool_paused`. Costs drop to the control plane, proxy and database only. |
| Resume the pool | `cp 'show("start", call("POST","/api/ui/pool/start",ADMIN))'` | The replenisher rebuilds the pool from nothing, which takes a few minutes: machines are created one at a time, then up to five are warmed at once. |
| Change the browser image | `fly secrets set -a fleet-control BROWSER_IMAGE=<registry/repository@sha256:…>` | Always by digest. This restarts the control planes. The secret applies while `pool_config.browser_image` is empty; a value there wins. Existing machines keep their image until they are destroyed; to roll the pool, pause and resume it. Read [what the real deploy taught](#what-the-real-deploy-taught-about-steel-and-fly) first: the readiness probe and the proxy depend on how Steel behaves. |
| Turn hang detection off | `fly secrets set -a fleet-control ASSIGNED_PROBE_ENABLED=false` | Restarts the control planes; sessions are not affected. The dead watcher then no longer ends a session whose browser has stopped answering. Not exercised on the live apps. |

## Roll back

Deploy the previous image by its label. Take the name from the release list you noted before deploying:

```sh
fly releases -a fleet-control --image | head -5
fly deploy -a fleet-control --strategy rolling --image registry.fly.io/fleet-control:<previous label>
(cd proxy && fly deploy -a fleet-proxy --image registry.fly.io/fleet-proxy:<previous label>)   # only if the proxy was deployed
```

- **Run it from the checkout of the commit you return to** (`git switch --detach <sha>`), so `fly.toml` matches the image.
- **The schema.** Migrations so far only add, so an older image runs against the current schema, and its release command finds nothing to do. A future migration that changes or drops something needs its own rollback plan, written before it ships.
- **How far back.** Any image labelled `main-2b71afc` or later is a safe target. Do not go back before the worker lease with two control planes running: older code runs its workers without the lease.
- **How long images last.** Fly's documentation doesn't say how long old images stay in its registry. Weeks later, rebuild from the commit instead: check it out and deploy as usual.

## What normal looks like

Measured on the live apps on 13 December 2026. Use them to judge whether something is off.

| What | Measured | Notes |
| --- | --- | --- |
| Session from a hot machine | 0.4–0.6 s | Includes one readiness look inside the machine. |
| Session by cold start | about 29 s | When no hot machine is free. Chromium's boot; answered only once its WebSocket connects. |
| Release (`DELETE`) | 1–15 s, at most 45 | Waits until Fly reports the machine stopped. `stop_confirmed: true`. |
| 10 sessions at once (5 hot, 5 cold) | 10 of 10 with working CDP | Hot ones in under a second, cold ones in about 30. |
| More requests than machines | `503 pool_exhausted` at once | Nothing left half-made. The client retries. |
| Control plane stopped cleanly (deploy) | lease moves in about 2 s | The API keeps answering from the other machine. |
| Control plane killed | workers resume in about 37 s | The lease has to expire (30 s) first. The API is unaffected; machines in flight are reconciled by the new leader. |
| Fly refusing creates | attempts 20, 40, 80, then 128 s apart | Each logged with Fly's reason. A session taken meanwhile was replaced by a warm-up within 30 s. |
| A live session whose Chromium is frozen | ended as `lost` 79 s after the freeze | Three not-ready looks 25 s apart; machine destroyed, proxy answers 410. |
| A live session under 15 minutes of CPU throttling | survived; readiness look 0.5–1.7 s (0.1 s unthrottled) | Four pages spinning; Fly throttled the machine from minute 5 (steal 92%). The look's limit is 10 s. |
| All 15 machines assigned | 179 readiness looks in 3 minutes, all answered | One look per assigned machine per watcher pass; Fly answered every one (no 429). |
| A hot machine whose Chromium is frozen | skipped and destroyed; the session came from another machine in 9.8 s | Destroy reason `hot_not_ready`. |
| Session past its TTL | ended at the next TTL pass (every 5 s), plus the stop | The machine is stopped and goes back to the cold pool. |
| A browser machine at rest | about 550 MB of 2 GB used | No out-of-memory kills seen. |

## When something is wrong

| You see | It means | Do |
| --- | --- | --- |
| `503 pool_exhausted` on create | Every machine is assigned or busy. | Clients retry. If it keeps happening, grow the pool. |
| `503 pool_paused` | Someone paused the pool. | Resume it. |
| `504 session_create_timeout` (after 213 s) | The database or Fly was slow; the session, if one was made, is being ended. | Retry. If repeated, read the control-plane log for the request ID in the error body. |
| Machines destroyed with reason `hot_not_ready`, `start_not_ready` or `start_unhealthy` | A browser did not take a WebSocket in time, before any session used it, and was replaced. One now and then is the system working. | Many in a row: the browser image or Fly's hosts are unwell. Check one machine's log: `fly logs -a fleet-browsers --machine <id>`. |
| A session ended as `lost` with reason `browser_not_ready`; log: `browser of session … has not answered for …s (3 not-ready looks)` | The session's browser did not take a WebSocket on three looks in a row, at least 30 seconds apart: it was hung. The machine was destroyed and replaced. | One now and then is the system working. If healthy sessions are being ended, turn the check off while you look (see [Pool operations](#pool-operations)). |
| Log: `Failed to create machine: Fly answered …` | Fly refuses to create browser machines. The line carries Fly's status and its reason, and says when the next attempt is. | Act on Fly's reason. Meanwhile creation backs off (20, 40, 80, then about 120 seconds between attempts) and `Not creating machines` is logged once per wait; warm-ups and sessions carry on with the machines that exist. It recovers by itself once Fly accepts a create. |
| Log: `Machine set-up did not complete` | Fly accepted a create but the new machine could not be stopped and configured; it will be destroyed, not used. Creation backs off the same way. | The cause is in the lines just before it. One is noise; a run of them means Fly is refusing updates or stops. |
| Session URL answers 502 | The proxy could not reach the machine or the control plane. | `fly logs -a fleet-proxy`: `Backend resolve` lines mean the control plane is unreachable; otherwise the browser machine is. |
| Session URL answers 410 | The session has ended (released, expired, or lost). | Nothing; create a new one. |
| No valid lease row for over a minute | No control plane is running workers: sessions still work, but the pool is not refilled and TTLs are not enforced. | `fly machines list -a fleet-control`; restart one: `fly machine restart <id> -a fleet-control`. |
| Proxy log lines tagged `proxy <region> [error]`, `blocked by NAW`, `invalid authority` | Fly's edge reporting internet scanners it blocked. Not from this code. | Nothing. |
| A health check failed for a few seconds right after a start | Fly's check ran before the process listened. | Nothing, if it passes afterwards. |

## Backup and restore

### What exists without doing anything

Fly snapshots the database volume daily and keeps each snapshot 5 days:

```sh
fly volumes list -a fleet-control-db                       # the volume's ID
fly volumes snapshots list <volume-id> -a fleet-control-db
```

### A dump before a risky change

Before a migration deploy. The dump is written on the database machine, fetched, and removed there. Keep it **outside the repository** (the repository root is the Docker build context) and readable only by you: it is production data.

```sh
mkdir -p ~/fleet-backups && chmod 700 ~/fleet-backups
TS=$(date +%Y%m%d-%H%M); R=/tmp/fleet-${TS}.dump; L="$HOME/fleet-backups/fleet-${TS}.dump"
fly ssh console -a fleet-control-db -C "sh -c 'PGPASSWORD=\$OPERATOR_PASSWORD pg_dump -h localhost -p 5433 -U postgres -Fc -f $R fleet_control && ls -l $R'"
fly ssh sftp get "$R" "$L" -a fleet-control-db && chmod 600 "$L"
fly ssh console -a fleet-control-db -C "rm -f $R"
pg_restore --list "$L" | grep -c 'TABLE DATA'        # needs a pg_restore at least as new as the server
```

Delete the dump once the change has settled.

### Restore

> **Not rehearsed.** No restore has been run against this database. The steps below are the plan; rehearse them on a copy before relying on them.

1. Pause the pool, then stop both control planes so nothing writes: `fly scale count 0 -a fleet-control --yes`.
2. Copy the dump to the database machine (`fly ssh sftp shell -a fleet-control-db`, then `put`), and restore in one transaction: `pg_restore --single-transaction --exit-on-error --clean --if-exists --no-owner -h localhost -p 5433 -U postgres -d fleet_control <file>`.
3. Start the control planes again: `fly scale count 2 -a fleet-control --yes`. Check the lease and `/ready` as in [Verify](#verify-after-a-deploy).
4. Browser machines created after the dump are unknown to the restored database. The dead watcher destroys machines on Fly that have no row; confirm with `fly machines list -a fleet-browsers` against `q "select id from machines where pool <> 'destroyed'"`, then resume the pool.

To restore from a volume snapshot instead, create a new volume from it (`fly volumes create pg_data --snapshot-id <id> -a fleet-control-db`) and attach it to a new database machine. Also not rehearsed.

## Known limits

- **A hung browser is detected in about a minute, not at once.** The dead watcher looks at every assigned machine once per pass and ends a session after three not-ready answers in a row: typically 60 to 75 seconds after the hang (79 measured), about 145 in the worst case. An answer that is not the probe's own verdict (a Fly error, Fly's 408, a timeout) never counts, so a slow Fly delays detection rather than ending healthy sessions. The counts are in the leader's memory, so a change of leader starts them again.
- **A crashed browser is relaunched, with nothing in it.** Steel relaunches Chromium in about 4 seconds: the client's connection drops, the session stays live with a fresh, empty browser, and the client can reconnect.
- **Not tested for hang detection:** a machine short of memory or swapping, and loads heavier than four busy pages.
- **One proxy machine.** A proxy deploy, restart or crash closes every open session connection. Sessions themselves survive; clients reconnect.
- **Browser state does not survive a stop.** A machine is stopped on release and started for its next session, so each session begins with a clean browser. Nothing persists between sessions by design.
- **A closed connection is noticed late.** Fly's edge passes a client's disconnect on 10 to 15 seconds later, so a session whose client has gone is cleaned up with that delay.

## What the real deploy taught about Steel and Fly

Each of these broke something on the first real deploy and is now handled in code. They matter again if the browser image or the Fly setup changes.

- **Steel answers `/v1/health` about 7 seconds after start, before it has launched Chromium.** CDP works about 28 seconds after boot. So a machine is ready only when a WebSocket upgrade succeeds, which the control plane tests by running a small Node script inside the machine through Fly's exec API.
- **A health check that passes is not a browser that works:** with Chromium frozen, `/v1/health` stays 200.
- **Steel listens on IPv4 only**, so it cannot be probed over the private network (IPv6), and Chromium's debugging port is bound to loopback, so a Fly TCP check on it never passes.
- **Chromium refuses a `Host` header that is not an IP address or `localhost`.** The proxy sends `Host: localhost` upstream.
- **Steel's viewer is `/v1/sessions/debug`.** `/viewer`, `/ui`, `/json/version` and `/` answer 404.
- **Steel's `/v1/sessions/current/live-details` evaluates JavaScript in the customer's pages**, so it must not be used as a health check.
- **Fly throttles a shared-CPU machine hard once its burst allowance is used** (steal above 90% after about five minutes of full load). The readiness look took up to 1.7 seconds then, against 0.1 normally, which is why the look at an assigned machine waits 10 seconds.
- **Fly answers 429 to a second metadata write to one machine sent straight after the first.** Registration writes one key.
- **Fly's exec API accepts timeouts above 5 seconds** (25 tried), and answers 408 when the command runs past its timeout. A 408 says the machine or Fly was slow, not that the browser is hung.
