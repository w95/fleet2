#!/usr/bin/env bash
# Runs the release command, python -m app.db.migrate, from a built
# control-plane image against a throwaway Postgres container. The first run
# must create the schema; the second must find nothing to do, and the
# read-only check mode must agree; neither may change anything.
#
#   .github/scripts/check-release-command.sh fleet-control:ci
#
# Both containers sit on an internal Docker network of their own: the
# database is reachable only from the release container, nothing is
# published on the host, and neither container can reach the internet.
set -euo pipefail

image="${1:?usage: $0 <control-plane image>}"
postgres_image="${POSTGRES_IMAGE:-postgres:16}"

suffix="${GITHUB_RUN_ID:-local}-$$"
network="release-check-$suffix"
db="release-check-db-$suffix"
database="release_check_test"
url="postgresql+asyncpg://fleet:fleet@$db:5432/$database"
workdir="$(mktemp -d)"

cleanup() {
  docker rm -f -v "$db" >/dev/null 2>&1 || true
  docker network rm "$network" >/dev/null 2>&1 || true
  rm -rf "$workdir"
}
trap cleanup EXIT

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
