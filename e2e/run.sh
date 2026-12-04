#!/usr/bin/env bash
# The end-to-end run behind `make e2e`: build the images, start the stack,
# run the tests in the runner container, keep the logs when anything fails,
# and always tear everything down (containers, network, volumes).
#
#   e2e/run.sh [pytest arguments...]
#
# E2E_KEEP=1 leaves the stack up afterwards, for debugging; tear it down
# with `docker compose -p fleet-e2e down -v` (from e2e/).
set -uo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
logs="$here/.logs"
compose=(docker compose -f "$here/docker-compose.yml" -p fleet-e2e --profile lease --profile runner)

down() {
  if [ "${E2E_KEEP:-}" = 1 ]; then
    echo "--- E2E_KEEP=1: leaving the stack up"
    return
  fi
  echo "--- tearing down"
  "${compose[@]}" down -v --remove-orphans --timeout 5 >/dev/null 2>&1 || true
}

collect() {
  mkdir -p "$logs"
  "${compose[@]}" ps -a > "$logs/ps.txt" 2>&1 || true
  for service in postgres migrate control control2 proxy fakefly fakebrowser; do
    "${compose[@]}" logs --no-color --timestamps "$service" > "$logs/$service.log" 2>&1 || true
  done
  echo "--- logs saved in $logs"
}

trap down EXIT

rm -rf "$logs"
started=$(date +%s)

echo "--- building images"
"${compose[@]}" build || { echo "build failed" >&2; exit 1; }

echo "--- starting the stack"
# Any leftover from an interrupted run of this project goes first.
"${compose[@]}" down -v --remove-orphans --timeout 5 >/dev/null 2>&1 || true
if ! "${compose[@]}" up -d --wait --wait-timeout 180 \
    postgres fakebrowser fakefly control control2 proxy; then
  echo "the stack did not come up" >&2
  collect
  exit 1
fi

echo "--- running the tests"
# --no-deps: the stack is up; compose would otherwise run migrate again.
"${compose[@]}" run --rm --no-deps runner python -m pytest "$@"
status=$?

if [ "$status" -ne 0 ]; then
  collect
  echo "--- the last lines of each control-plane log:"
  for service in control control2; do
    echo "--- $service"
    tail -n 40 "$logs/$service.log" 2>/dev/null || true
  done
fi
echo "--- e2e finished with status $status in $(( $(date +%s) - started ))s"
exit "$status"
