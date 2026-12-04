"""When each worker loop last completed a cycle in this process (``/ready``).

Each loop records the instant, on the monotonic clock, at which a cycle it
ran returned. Only that counts: an iteration in which this process did not
lead ran no cycle, and a cycle that ended in an exception reaching the loop
(``NotLeader`` raised by a gate, or an unexpected error) did not complete.
Failures a cycle handles itself (one machine that could not be created, one
session that could not be released) do not stop it completing. A leader
whose loop is stuck, or whose cycles keep failing outright, therefore shows
a growing age; a process that has never led shows none.

In memory and per process: one clock read and one dict store per cycle, no
I/O, no lock (the loops and the route share one event loop). Lost at
restart, which is what "since its last completed cycle here" means.
"""

import time
from collections.abc import Callable

# The loops, by the names their tasks have in the lifespan (app/main.py).
TTL_ENFORCER = "ttl_enforcer"
REPLENISHER = "replenisher"
DESTROY_PROCESSOR = "destroy_processor"
DEAD_WATCHER = "dead_watcher"
WORKERS = (TTL_ENFORCER, REPLENISHER, DESTROY_PROCESSOR, DEAD_WATCHER)


class WorkerCycles:
    """The last completed cycle of each loop, on ``clock`` (``time.monotonic``)."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._completed: dict[str, float] = {}

    def completed(self, worker: str) -> None:
        """Record that a cycle of ``worker`` has just completed."""
        self._completed[worker] = self._clock()

    def seconds_since_last(self) -> dict[str, float | None]:
        """For every loop in ``WORKERS``, the seconds since its last
        completed cycle in this process, or None if none has completed."""
        now = self._clock()
        return {
            worker: (now - self._completed[worker]) if worker in self._completed else None
            for worker in WORKERS
        }

    def clear(self) -> None:
        """Forget every cycle (tests)."""
        self._completed.clear()


# The one record of this process.
worker_cycles = WorkerCycles()
