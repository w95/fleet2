"""The interleaving helpers themselves: a gate that did not hold would let a
race test pass without ever creating the race."""

import asyncio

import pytest

from tests.pg.helpers import Gate, gated

# Nothing here touches the database, but the whole tier skips without one and
# refuses an unsafe URL (tests/test_pg_safety.py).
pytestmark = pytest.mark.usefixtures("pg_url")


async def _settle() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


@pytest.mark.parametrize("where", ["before", "after"])
async def test_gated_holds_the_call_until_the_gate_opens(where):
    calls = []

    async def work(value):
        calls.append(value)
        return value * 2

    gate = Gate()
    task = asyncio.create_task(gated(work, **{where: gate})(21))
    await gate.reached()
    await _settle()

    assert gate.is_reached and not gate.is_open
    assert not task.done()
    assert calls == ([] if where == "before" else [21])

    gate.open()
    assert await task == 42
    assert calls == [21]
    # An open gate holds nobody.
    assert await gated(work, **{where: gate})(1) == 2


async def test_gate_waits_are_bounded():
    with pytest.raises(TimeoutError):
        await Gate(timeout=0.05).reached()
    with pytest.raises(TimeoutError):
        await Gate(timeout=0.05).wait()
