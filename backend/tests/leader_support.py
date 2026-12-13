"""Shared helpers for the tests of the worker lease and the worker gating, in
both tiers: a clock the test moves, a Fly mock that records whether the
process led at the moment of each call, and a way to run exactly one cycle of
a worker loop.
"""

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

from app.workers import leader
from tests.worker_support import fly


class FakeClock:
    """The lease's monotonic clock, moved only by the test."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds

    def stall(self) -> None:
        """Move exactly to the local deadline of an attempt made now: the
        first instant at which the process no longer leads."""
        self.advance(leader.LEASE_SECONDS - leader.SAFETY_MARGIN_SECONDS)


class Switch:
    """An ``is_leader`` check the test flips, counting the times it is asked.
    Also a ``Leadership`` for the loops: a cycle begins when it answers True,
    and the cycle's check is the switch itself."""

    def __init__(self, leading: bool = True) -> None:
        self.leading = leading
        self.asked = 0

    def __call__(self) -> bool:
        self.asked += 1
        return self.leading

    def lose(self, *args, **kwargs) -> None:
        self.leading = False

    def begin_cycle(self):
        return self if self() else None


class AlwaysLeads:
    """A ``Leadership`` that admits every cycle, whose check always passes."""

    def begin_cycle(self):
        return lambda: True


def answers(*values: bool):
    """An ``is_leader`` check that gives ``values`` in turn, then the last
    one for ever."""
    remaining = list(values)

    def is_leader() -> bool:
        return remaining.pop(0) if len(remaining) > 1 else remaining[0]

    return is_leader


class LeadingFly:
    """A mocked MachineService. ``calls`` holds ``(name, leading)`` for every
    call, ``leading`` being what ``is_leader()`` answered when the call was
    made. ``after(name, nth, fn)`` runs ``fn`` while the ``nth`` call of
    ``name`` is in flight, so it has happened by the time the call returns.

    A read by ID answers the entry in ``entries`` for the machine, else the
    next of ``read_states``, else ``stopped``.
    """

    CALLS = (
        "create_machine", "start_machine", "stop_machine", "destroy_machine",
        "wait_for_state", "cordon", "uncordon", "set_metadata", "update_machine",
        "find_machine", "list_machines", "browser_ready", "assigned_browser_ready",
    )

    def __init__(self, is_leader) -> None:
        self.is_leader = is_leader
        self.calls: list[tuple[str, bool]] = []
        self.args: list[tuple[str, tuple]] = []
        self.hooks: dict[tuple[str, int], object] = {}
        self.read_states: list[str] = []
        self.entries: dict[str, dict] = {}
        self.listed: list[dict] = []
        self.created = {"id": "m_new", "private_ip": "fdaa::9", "config": {}}
        self.svc = MagicMock()
        for name in self.CALLS:
            setattr(self.svc, name, AsyncMock(side_effect=self._call(name)))

    def _last_power(self, machine_id: str) -> str | None:
        for name, args in reversed(self.args):
            if name in ("start_machine", "stop_machine") and args[:1] == (machine_id,):
                return name
        return None

    def after(self, name: str, nth: int, fn) -> None:
        self.hooks[(name, nth)] = fn

    @property
    def names(self) -> list[str]:
        return [name for name, _ in self.calls]

    def _call(self, name):
        async def call(*args, **kwargs):
            self.calls.append((name, self.is_leader()))
            self.args.append((name, args))
            result = None
            if name == "create_machine":
                result = {**self.created, "config": {}}
            elif name in ("wait_for_state", "browser_ready", "assigned_browser_ready"):
                result = True
            elif name == "list_machines":
                result = list(self.listed)
            elif name == "find_machine":
                if args[0] in self.entries:
                    result = self.entries[args[0]]
                else:
                    started = any(
                        n == "start_machine" for n, _ in self.calls
                    ) and self._last_power(args[0]) == "start_machine"
                    if started and not self.read_states:
                        # A machine this mock started: running, its browser
                        # healthy, as Fly's check says.
                        result = fly(args[0], "started", started_ago=1)
                    else:
                        state = self.read_states.pop(0) if self.read_states else "stopped"
                        result = {"id": args[0], "state": state}
            hook = self.hooks.get((name, self.names.count(name)))
            if hook is not None:
                hook()
            return result

        return call


def after_nth(monkeypatch, owner, name: str, nth: int, fn) -> list[int]:
    """Wrap the coroutine function ``owner.name`` so that ``fn`` runs just as
    its ``nth`` call returns: the instant inside that step at which, say,
    leadership passes. Returns a list that is non-empty once it has fired."""
    real = getattr(owner, name)
    seen = 0
    fired: list[int] = []

    async def wrapper(*args, **kwargs):
        nonlocal seen
        result = await real(*args, **kwargs)
        seen += 1
        if seen == nth:
            fired.append(seen)
            fn()
        return result

    monkeypatch.setattr(owner, name, wrapper)
    return fired


class CycleDone(BaseException):
    """Ends a worker loop where it would sleep until its next cycle."""


class _OneCycleAsyncio:
    """``asyncio`` as one worker module sees it, with its between-cycles sleep
    ending the loop and its shorter pauses skipped."""

    def __init__(self, interval: float, cycles: int, on_sleep) -> None:
        self.interval = interval
        self.left = cycles
        self.on_sleep = on_sleep

    def __getattr__(self, name):
        return getattr(asyncio, name)

    async def sleep(self, seconds, *args):
        if seconds == self.interval:
            self.left -= 1
            if self.left <= 0:
                raise CycleDone
            if self.on_sleep is not None:
                self.on_sleep()
        await asyncio.sleep(0)


async def run_cycles(monkeypatch, module, loop, *, cycles: int = 1, on_sleep=None) -> None:
    """Run ``loop`` (a coroutine of ``module``'s worker loop) for ``cycles``
    intervals. ``on_sleep`` runs between two of them."""
    with monkeypatch.context() as patch:
        patch.setattr(
            module, "asyncio", _OneCycleAsyncio(module.INTERVAL_SECONDS, cycles, on_sleep)
        )
        try:
            await asyncio.wait_for(loop, 20)
        except CycleDone:
            pass


def utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
