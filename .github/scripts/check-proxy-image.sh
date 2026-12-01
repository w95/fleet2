#!/usr/bin/env bash
# Starts a built proxy image as built, with no network, and checks that it
# runs as a non-root user and answers on its port (8080, unprivileged). The
# request is the health check (a host outside the proxy domain), which the
# proxy answers itself without calling anything.
#
#   .github/scripts/check-proxy-image.sh fleet-proxy:ci
set -euo pipefail

image="${1:?usage: $0 <proxy image>}"
container="proxy-check-${GITHUB_RUN_ID:-local}-$$"

cleanup() {
  status=$?
  if [ "$status" -ne 0 ] && docker container inspect "$container" >/dev/null 2>&1; then
    echo "--- proxy log" >&2
    docker logs "$container" >&2 2>&1 || true
  fi
  docker rm -f -v "$container" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Placeholder settings: the proxy refuses to start without them, and with
# --network none none of them can be reached.
docker run -d --name "$container" --network none \
  -e PROXY_DOMAIN=proxy.invalid \
  -e FLY_BROWSER_APP=check \
  -e FLYCAST_ADDR='[::1]:9' \
  -e BACKEND_URL=http://127.0.0.1:9 \
  -e INTERNAL_API_TOKEN=check \
  "$image" >/dev/null

body=""
for _ in $(seq 1 30); do
  if body="$(docker exec "$container" wget -qO- http://127.0.0.1:8080/ 2>/dev/null)"; then
    break
  fi
  body=""
  sleep 1
done
[ -n "$body" ] || { echo "the proxy did not answer on 8080" >&2; exit 1; }
echo "$body" | grep -q '"status":"ok"'

uid="$(docker exec "$container" stat -c %u /proc/1)"
[ "$uid" != 0 ] || { echo "the proxy runs as root" >&2; exit 1; }
echo "proxy: answered on 8080 as uid $uid"
