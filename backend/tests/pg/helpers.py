"""Helpers for Postgres-tier tests: row builders and interleaving control."""

import asyncio
import functools
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

from app.db.models import Machine

T = TypeVar("T")

# Upper bound on any wait in these helpers, so a broken interleaving fails
# the test instead of hanging the run.
DEFAULT_TIMEOUT = 10.0


def make_machine(machine_id: str, pool: str = "hot", **overrides: Any) -> Machine:
    """A Machine row with test defaults. Pass it to the seed fixture."""
    fields: dict[str, Any] = {
        "id": machine_id,
        "pool": pool,
        "fly_app": "fleet-browsers-test",
        "region": "iad",
        "size": "shared-cpu-2x",
        "image": "registry.fly.io/fleet/steel-browser:test",
    }
    fields.update(overrides)
    return Machine(**fields)


class Gate:
    """Holds a coroutine at a chosen point until the test opens it.

    Code under test awaits ``wait()`` (usually through ``gated``). The test
    awaits ``reached()`` to know the coroutine has got there, does whatever
    must happen in between, then calls ``open()``. Every wait is bounded by
    ``timeout`` seconds.
    """

    def __init__(self, timeout: float = DEFAULT_TIMEOUT) -> None:
        self.timeout = timeout
        self._arrived = asyncio.Event()
        self._opened = asyncio.Event()

    async def wait(self) -> None:
        """Called by the held coroutine: signal arrival, then wait to be let through."""
        self._arrived.set()
        await asyncio.wait_for(self._opened.wait(), self.timeout)

    async def reached(self) -> None:
        """Called by the test: wait until some coroutine is held at the gate."""
        await asyncio.wait_for(self._arrived.wait(), self.timeout)

    def open(self) -> None:
        """Let every held coroutine, and any later arrival, through."""
        self._opened.set()

    @property
    def is_reached(self) -> bool:
        return self._arrived.is_set()

    @property
    def is_open(self) -> bool:
        return self._opened.is_set()


def gated(
    fn: Callable[..., Awaitable[T]],
    *,
    before: Gate | None = None,
    after: Gate | None = None,
) -> Callable[..., Awaitable[T]]:
    """Wrap an async callable so each call stops at ``before`` and/or ``after``.

    Place it around a call with monkeypatch, for example::

        gate = Gate()
        monkeypatch.setattr(module, "claim_hot_machine",
                            gated(operations.claim_hot_machine, after=gate))
    """

    @functools.wraps(fn)
    async def wrapper(*args: Any, **kwargs: Any) -> T:
        if before is not None:
            await before.wait()
        result = await fn(*args, **kwargs)
        if after is not None:
            await after.wait()
        return result

    return wrapper


async def run_together(
    n: int,
    fn: Callable[[int], Awaitable[T]],
    *,
    timeout: float = DEFAULT_TIMEOUT,
) -> list[T]:
    """Run ``fn(0) .. fn(n - 1)`` concurrently, all released at the same moment.

    A barrier holds every caller until all ``n`` have started, so none gets
    ahead by being scheduled first. Returns results in caller order; the
    first exception propagates.
    """
    barrier = asyncio.Barrier(n)

    async def one(i: int) -> T:
        await barrier.wait()
        return await fn(i)

    return await asyncio.wait_for(asyncio.gather(*(one(i) for i in range(n))), timeout)
