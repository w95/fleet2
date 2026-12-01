#!/usr/bin/env bash
# Runs the release command, python -m app.db.migrate, from a built
# control-plane image against a throwaway Postgres container. The first run
# must create the schema; the second must find nothing to do, and the
# read-only check mode must agree; neither may change anything. Then starts
# the image as built, on the migrated database, and checks that it serves the
# dashboard. Every container from the image runs as the image's own user,
# which must not be root.
#
#   .github/scripts/check-release-command.sh fleet-control:ci
#
# All containers sit on an internal Docker network of their own: the
# database is reachable only from the image's containers, nothing is
# published on the host, and no container can reach the internet.
set -euo pipefail

image="${1:?usage: $0 <control-plane image>}"
postgres_image="${POSTGRES_IMAGE:-postgres:16}"

suffix="${GITHUB_RUN_ID:-local}-$$"
network="release-check-$suffix"
db="release-check-db-$suffix"
app="release-check-app-$suffix"
database="release_check_test"
url="postgresql+asyncpg://fleet:fleet@$db:5432/$database"
workdir="$(mktemp -d)"

cleanup() {
  status=$?
  if [ "$status" -ne 0 ] && docker container inspect "$app" >/dev/null 2>&1; then
    echo "--- control plane log" >&2
    docker logs "$app" >&2 2>&1 || true
  fi
  docker rm -f -v "$app" >/dev/null 2>&1 || true
  docker rm -f -v "$db" >/dev/null 2>&1 || true
  docker network rm "$network" >/dev/null 2>&1 || true
  rm -rf "$workdir"
}
trap cleanup EXIT

echo "--- the image's user: expect not root"
uid="$(docker run --rm --network none "$image" id -u)"
echo "uid $uid"
[ "$uid" != 0 ] || { echo "the image runs as root" >&2; exit 1; }

docker network create --internal "$network" >/dev/null
docker run -d --name "$db" --network "$network" \
  -e POSTGRES_USER=fleet -e POSTGRES_PASSWORD=fleet -e POSTGRES_DB="$database" \
  "$postgres_image" >/dev/null

# Over TCP, so the server that answers is the final one, not the temporary
# server the image's entrypoint runs while it initialises.
ready=""
for _ in $(seq 1 60); do
  if docker exec "$db" pg_isready -q -h "$db" -U fleet -d "$database"; then
    ready=1
    break
  fi
  sleep 1
done
[ -n "$ready" ] || { echo "Postgres did not become ready" >&2; exit 1; }

release() {
  docker run --rm --network "$network" -e DATABASE_URL="$url" "$image" \
    python -m app.db.migrate "$@"
}

# Schema (without pg_dump's per-run \restrict keys) and the rows the
# migrations write.
picture() {
  docker exec "$db" pg_dump -U fleet --schema-only --no-owner "$database" \
    | grep -Ev '^\\(un)?restrict'
  docker exec "$db" psql -U fleet -d "$database" -tA \
    -c "SELECT version_num FROM alembic_version" \
    -c "SELECT * FROM pool_config"
}

echo "--- first run: expect the schema to be created"
release 2>&1 | tee "$workdir/first.log"
grep -q "done: created" "$workdir/first.log"
picture > "$workdir/before.txt"

echo "--- second run: expect nothing to do"
release 2>&1 | tee "$workdir/second.log"
grep -q "done: current" "$workdir/second.log"
picture > "$workdir/after.txt"

diff -u "$workdir/before.txt" "$workdir/after.txt"

echo "--- check mode: expect current, read-only"
release --check 2>&1 | tee "$workdir/check.log"
grep -q "check: current" "$workdir/check.log"
picture > "$workdir/after-check.txt"

diff -u "$workdir/before.txt" "$workdir/after-check.txt"
echo "release command: created the schema, then found nothing to do; check mode agreed"

echo "--- the image as built: expect it to serve the dashboard"
# Paused, so the replenisher creates no machines. There is no Fly token and
# no route out of the network either; with no machines and no sessions the
# other workers have nothing to do.
docker exec "$db" psql -U fleet -d "$database" -qc "UPDATE pool_config SET paused = true"
docker run -d --name "$app" --network "$network" -e DATABASE_URL="$url" "$image" >/dev/null

# Fetches a path from the server inside its own container; prints the body.
fetch() {
  docker exec "$app" python -c '
import sys, urllib.request
with urllib.request.urlopen("http://127.0.0.1:8080" + sys.argv[1], timeout=5) as r:
    sys.stdout.write(r.read().decode())
' "$1"
}

up=""
for _ in $(seq 1 30); do
  if fetch /health >/dev/null 2>&1; then
    up=1
    break
  fi
  sleep 1
done
[ -n "$up" ] || { echo "the control plane did not start" >&2; exit 1; }

# The server process, not just the image's default user.
server_uid="$(docker exec "$app" python -c 'import os; print(os.stat("/proc/1").st_uid)')"
echo "server uid $server_uid"
[ "$server_uid" != 0 ] || { echo "the server runs as root" >&2; exit 1; }

fetch / > "$workdir/index.html"
grep -q '<div id="root">' "$workdir/index.html"
asset="$(grep -o '/assets/[^"]*\.js' "$workdir/index.html" | head -n 1)"
[ -n "$asset" ] || { echo "index.html names no script under /assets" >&2; exit 1; }
fetch "$asset" > "$workdir/asset.js"
[ -s "$workdir/asset.js" ]
echo "control plane: served / and $asset as uid $server_uid"
