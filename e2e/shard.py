#!/usr/bin/env python3
"""Split the end-to-end test files into shards for CI.

    e2e/shard.py <index> <count>    print shard <index> of <count> (1-based)
    e2e/shard.py --check <count>    check the shards and print them

CI runs each shard on its own runner, with its own stack (see the E2E job in
.github/workflows/ci.yml): `make e2e E2E_ARGS="$(python3 e2e/shard.py 1 4)"`.
`make e2e` without arguments still runs everything on one stack.

The files on disk are the input, so every `tests/test_*.py` is in exactly one
shard by construction: a new file needs no change here. Files are spread by
their weight, heaviest first onto the lightest shard, and each shard keeps
the files in name order, the order the whole suite runs them in. A file not
in WEIGHTS gets DEFAULT_WEIGHT.

Each test leaves the pool as it found it (tests/conftest.py), so a shard's
files do not depend on the files of another.
"""

from __future__ import annotations

import sys
from pathlib import Path

TESTS = Path(__file__).resolve().parent / "tests"

# Seconds each file took in CI on 13 December 2026 (137 tests, 42 minutes on
# one stack). Only the proportions matter. Refresh them when the shards
# drift apart: the times are in the log of any E2E run.
WEIGHTS = {
    "test_00_release_command.py": 4,
    "test_10_pool.py": 13,
    "test_20_sessions.py": 72,
    "test_30_auth.py": 71,
    "test_35_errors.py": 17,
    "test_36_ready.py": 1,
    "test_40_release.py": 90,
    "test_45_concurrency.py": 152,
    "test_50_ttl.py": 134,
    "test_60_dead_watcher.py": 208,
    "test_62_boot.py": 392,
    "test_65_allocation_checks.py": 22,
    "test_70_allocation_faults.py": 294,
    "test_75_release_faults.py": 302,
    "test_80_pool_stop.py": 56,
    "test_85_hardening.py": 33,
    "test_88_proxy.py": 151,
    "test_90_lease.py": 126,
    "test_92_database_stall.py": 52,
    "test_93_graceful_shutdown.py": 168,
    "test_95_restart.py": 187,
}
DEFAULT_WEIGHT = 120


def test_files() -> list[str]:
    return sorted(p.name for p in TESTS.glob("test_*.py"))


def shards(count: int, files: list[str] | None = None) -> list[list[str]]:
    """The files in ``count`` shards, each in name order."""
    if count < 1:
        raise ValueError("the shard count must be at least 1")
    files = test_files() if files is None else files
    bins: list[list[str]] = [[] for _ in range(count)]
    loads = [0] * count
    # Heaviest first; ties by name, so the result depends on nothing else.
    for name in sorted(files, key=lambda f: (-WEIGHTS.get(f, DEFAULT_WEIGHT), f)):
        lightest = min(range(count), key=lambda i: (loads[i], i))
        bins[lightest].append(name)
        loads[lightest] += WEIGHTS.get(name, DEFAULT_WEIGHT)
    return [sorted(b) for b in bins]


def check(count: int) -> None:
    """Every file in exactly one shard, and no shard empty."""
    files = test_files()
    parts = shards(count, files)
    flat = [name for part in parts for name in part]
    assert files, f"no test files under {TESTS}"
    assert sorted(flat) == files, "the shards do not cover the files exactly once"
    assert all(parts), "a shard is empty: fewer files than shards"
    for index, part in enumerate(parts, 1):
        weight = sum(WEIGHTS.get(name, DEFAULT_WEIGHT) for name in part)
        print(f"shard {index}/{count}: about {weight}s, {len(part)} files: {' '.join(part)}")
    unknown = [name for name in files if name not in WEIGHTS]
    if unknown:
        print(f"no weight yet (counted as {DEFAULT_WEIGHT}s): {' '.join(unknown)}")


def main(argv: list[str]) -> int:
    try:
        if len(argv) == 2 and argv[0] == "--check":
            check(int(argv[1]))
            return 0
        if len(argv) == 2:
            index, count = int(argv[0]), int(argv[1])
            if not 1 <= index <= count:
                raise ValueError(f"shard {index} is not between 1 and {count}")
            print(" ".join(f"tests/{name}" for name in shards(count)[index - 1]))
            return 0
    except ValueError as e:
        print(f"shard.py: {e}", file=sys.stderr)
        return 2
    print(__doc__.strip().split("\n\n")[1], file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
