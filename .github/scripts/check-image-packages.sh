#!/usr/bin/env bash
# Checks the Python packages in a built control-plane image: exactly the
# runtime lock (requirements.txt, which the image keeps in /app), each at its
# locked version, and no test package. The base image is pinned by digest
# and pip checks every file against its locked hash, so an image that passes
# holds the same packages as any other build of the same commit.
#
#   .github/scripts/check-image-packages.sh fleet-control:ci
#
# Runs inside the image, as its own user, with no network.
set -euo pipefail

image="${1:?usage: $0 <control-plane image>}"

docker run --rm -i --network none "$image" python - <<'EOF'
import importlib.metadata
import re
import sys

from pip._vendor.packaging.markers import Marker
from pip._vendor.packaging.utils import canonicalize_name

# Installed by the base image (python:3.11-slim), not from the lock. Allowed
# in the image; if the lock pins one, the locked version must be installed.
BASE = {"pip", "setuptools", "wheel", "packaging"}
# The direct test dependencies (backend/requirements-test.in).
TEST = {"pytest", "pytest-asyncio", "pytest-httpx", "aiosqlite"}

# "name==version \" or "name==version ; marker \"
pin = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)==([^\s;\\]+)\s*(?:;\s*(.*?))?\s*\\?$")

locked = set()
with open("requirements.txt") as f:
    for line in f:
        m = pin.match(line)
        if m and (m[3] is None or Marker(m[3]).evaluate()):
            locked.add((canonicalize_name(m[1]), m[2]))

installed = {
    (canonicalize_name(d.metadata["Name"]), d.version)
    for d in importlib.metadata.distributions()
}
locked_names = {n for n, _ in locked}
extra = {p for p in installed - locked if p[0] not in BASE or p[0] in locked_names}

problems = [f"installed, not in the lock: {n}=={v}" for n, v in sorted(extra)]
problems += [f"in the lock, not installed: {n}=={v}" for n, v in sorted(locked - installed)]
problems += [f"test package in the image: {n}=={v}" for n, v in sorted(installed) if n in TEST]
if not locked:
    problems.append("no pins read from requirements.txt")
if problems:
    print("\n".join(problems), file=sys.stderr)
    sys.exit(1)
print(f"image packages: exactly the {len(locked)} in the runtime lock, no test package")
EOF
