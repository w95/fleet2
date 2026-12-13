"""A session's hot claim probes the machine's browser before handing it out.

Fly's ``started`` and ``steel_health`` do not show that Chromium still runs:
on real Fly, a hung Chromium (SIGSTOP) left /v1/health answering 200 while
the exec readiness probe answered exit 5 ``TIMEOUT`` on every look, about 3
seconds each; a crashed one (SIGKILL) was relaunched by Steel and the probe
answered ``READY`` again within 4 seconds. So a hot machine Fly reports
started is probed (``PoolManager._probe_hot``): ready → handed out; not
ready on two looks → ``starting → destroy_queue`` (``hot_not_ready``) and
the next machine is tried; not ready, then ready → handed out; an answer
that says nothing (``ReadinessUnknown``, a transport error, a look out of
time) → handed out on Fly's ``started`` with a warning (fail open).
"""

import asyncio
import logging
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

from app.services import pool_manager
from app.services.pool_manager import ClientGone, PoolManager
from app.services.proxy_service import ProxyService
from tests.worker_support import (
    commit,
    file_engine,
    flow_service,
    machine,
    row,
    sessions_for,
    transitions,
)


@pytest_asyncio.fixture
async def engine(tmp_path):
    engine = await file_engine(tmp_path / "hot.db")
    yield engine
    await engine.dispose()


@pytest.fixture
def factory(engine):
    return sessions_for(engine)


@pytest.fixture(autouse=True)
def no_pause(monkeypatch):
    monkeypatch.setattr(pool_manager, "HOT_RECHECK_PAUSE_SECONDS", 0)


def make_pm(svc, factory) -> PoolManager:
    return PoolManager(svc, MagicMock(), ProxyService(svc), session_factory=factory)


def probes(svc, machine_id=None) -> list[tuple]:
    return [r for r in svc.health_reads if machine_id is None or r[0] == machine_id]


async def test_a_ready_hot_machine_is_handed_out_after_one_probe(factory):
    await commit(factory, machine("h1", "hot"))
    svc = flow_service()

    view = await make_pm(svc, factory).create_session(ttl=300)

    assert view["machine_id"] == "h1"
    assert probes(svc) == [("h1", "ready")]
    svc.start_machine.assert_not_called()


async def test_not_ready_twice_is_never_handed_out_and_the_next_hot_machine_serves(factory):
    await commit(factory, machine("h1", "hot"), machine("h2", "hot"))
    svc = flow_service()
    order = []
    answer = svc.browser_ready.side_effect

    async def first_is_dead(machine_id):
        if not order:
            order.append(machine_id)
            svc.browser_override[machine_id] = "dead"
        return await answer(machine_id)

    svc.browser_ready.side_effect = first_is_dead

    view = await make_pm(svc, factory).create_session(ttl=300)

    dead = order[0]
    assert view["machine_id"] != dead
    assert [r[1] for r in probes(svc, dead)] == ["reset", "reset"]
    stored = await row(factory, dead)
    assert (stored.pool, stored.session_id) == ("destroy_queue", None)
    assert (await transitions(factory, dead))[-1] == (
        "starting", "destroy_queue", "hot_not_ready"
    )


async def test_with_no_other_hot_machine_the_cold_path_serves(factory):
    await commit(factory, machine("h1", "hot"), machine("c1", "cold"))
    svc = flow_service()
    svc.browser_override["h1"] = "dead"

    view = await make_pm(svc, factory).create_session(ttl=300)

    assert view["machine_id"] == "c1"
    svc.start_machine.assert_awaited_once_with("c1")
    assert (await row(factory, "h1")).pool == "destroy_queue"


async def test_not_ready_then_ready_is_handed_out(factory):
    """A crashed Chromium Steel relaunches within seconds: the second look
    is what it is for."""
    await commit(factory, machine("h1", "hot"))
    svc = flow_service()
    svc.browser_override["h1"] = ["dead", "ready"]

    view = await make_pm(svc, factory).create_session(ttl=300)

    assert view["machine_id"] == "h1"
    assert [r[1] for r in probes(svc, "h1")] == ["reset", "ready"]


@pytest.mark.parametrize(
    "answers",
    [["unknown"], ["dead", "unknown"]],
    ids=["unknown", "not-ready-then-unknown"],
)
async def test_an_unknown_answer_fails_open(factory, caplog, answers):
    await commit(factory, machine("h1", "hot"))
    svc = flow_service()
    svc.browser_override["h1"] = list(answers)

    with caplog.at_level(logging.WARNING):
        view = await make_pm(svc, factory).create_session(ttl=300)

    assert view["machine_id"] == "h1"
    assert "handing it out on Fly's started (fail open)" in caplog.text
    assert (await row(factory, "h1")).pool == "assigned"


async def test_a_look_that_runs_out_of_time_fails_open(factory, monkeypatch, caplog):
    monkeypatch.setattr(pool_manager, "HOT_PROBE_SECONDS", 0.05)
    await commit(factory, machine("h1", "hot"))
    svc = flow_service()

    async def hang(machine_id):
        await asyncio.sleep(10)

    svc.browser_ready = AsyncMock(side_effect=hang)

    with caplog.at_level(logging.WARNING):
        view = await make_pm(svc, factory).create_session(ttl=300)

    assert view["machine_id"] == "h1"
    assert "fail open" in caplog.text


async def test_a_hung_chromium_costs_two_looks_and_the_pause(factory, monkeypatch):
    """Real Fly: each look answers exit 5 TIMEOUT after about 3 seconds."""
    monkeypatch.setattr(pool_manager, "HOT_RECHECK_PAUSE_SECONDS", 0.05)
    await commit(factory, machine("h1", "hot"), machine("c1", "cold"))
    svc = flow_service()
    looks = []
    answer = svc.browser_ready.side_effect

    async def hung(machine_id):
        if machine_id == "h1":
            looks.append(asyncio.get_running_loop().time())
            await asyncio.sleep(0.1)  # the script's own timeout, in small
            return False
        return await answer(machine_id)

    svc.browser_ready.side_effect = hung

    view = await make_pm(svc, factory).create_session(ttl=300)

    assert view["machine_id"] == "c1"
    assert len(looks) == 2 and looks[1] - looks[0] >= 0.15


async def test_the_probe_holds_no_connection(engine, factory):
    await commit(factory, machine("h1", "hot"))
    svc = flow_service()
    seen = []
    answer = svc.browser_ready.side_effect

    async def counted(machine_id):
        seen.append(engine.pool.checkedout())
        return await answer(machine_id)

    svc.browser_ready.side_effect = counted

    await make_pm(svc, factory).create_session(ttl=300)

    assert seen == [0]


async def test_a_client_gone_during_the_probe_returns_the_machine_to_hot(factory):
    """The existing pattern: nothing is committed, the checked machine goes
    back to hot."""
    from tests.test_create_bounds import drain

    await commit(factory, machine("h1", "hot"))
    svc = flow_service()
    gone = AsyncMock(return_value=True)

    with pytest.raises(ClientGone):
        await make_pm(svc, factory).create_session(ttl=300, is_disconnected=gone)
    await drain()

    assert (await row(factory, "h1")).pool == "hot"
    assert probes(svc) == [("h1", "ready")]


async def test_the_skip_is_guarded_on_the_claim(factory):
    """A machine moved on while it was probed is not queued for destroy."""
    from sqlalchemy import update

    from app.db.models import Machine

    await commit(factory, machine("h1", "hot"))
    svc = flow_service()

    async def dead_and_moved(machine_id):
        async with factory() as db:
            await db.execute(update(Machine).values(generation=Machine.generation + 5))
            await db.commit()
        return False

    svc.browser_ready = AsyncMock(side_effect=dead_and_moved)

    with pytest.raises(pool_manager.NoMachines):
        await make_pm(svc, factory).create_session(ttl=300)

    assert (await row(factory, "h1")).pool == "starting"


# ---------------------------------------------------------------------------
# Fly's 408 is seen, through the real browser_ready and a real look
# ---------------------------------------------------------------------------


def _real_fly(exec_delay: float, exec_status: int = 408):
    """A real MachineService over a mocked transport: the machine reads
    started (steel_health passing, booted long ago), exec answers
    ``exec_status`` after ``exec_delay`` seconds (Fly's 408 comes only once
    the exec's own timeout has passed), everything else 200."""
    import time

    import httpx

    from app.services.machine_service import MachineService
    from tests.worker_support import fly

    execs = []

    async def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/exec"):
            execs.append(time.monotonic())
            await asyncio.sleep(exec_delay)
            return httpx.Response(exec_status, json={"error": "deadline_exceeded: context deadline exceeded"})
        if request.method == "GET" and "/machines/" in path:
            machine_id = path.rsplit("/", 1)[-1]
            return httpx.Response(200, json=fly(machine_id, "started", started_ago=600))
        return httpx.Response(200, json={"ok": True})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    svc = MachineService(http_client=client)
    svc._base_url, svc._app, svc._token = "http://fly.test/v1", "fleet-browsers", "t"
    return svc, execs


async def test_a_408_after_the_exec_timeout_is_not_ready_and_twice_skips(factory, monkeypatch):
    """The times scaled down: the exec's timeout stands at 0.2s, so Fly's
    408 arrives after 0.2s; a look is bounded at 0.4s (8 against 5 in the
    product). Both looks see the 408 as not ready, and the machine is
    queued for destroy."""
    monkeypatch.setattr(pool_manager, "HOT_PROBE_SECONDS", 0.4)
    await commit(factory, machine("h1", "hot"))
    svc, execs = _real_fly(exec_delay=0.2)

    with pytest.raises(pool_manager.NoMachines):
        await make_pm(svc, factory).create_session(ttl=300)

    assert len(execs) == 2
    assert (await transitions(factory, "h1"))[-1] == ("starting", "destroy_queue", "hot_not_ready")


async def test_with_a_look_no_longer_than_the_exec_timeout_the_408_is_lost(factory, monkeypatch, caplog):
    """The bug the bound prevents: a look that ends with the exec's own
    timeout cuts the 408 off, and the hung machine is handed out as
    'unknown'."""
    monkeypatch.setattr(pool_manager, "HOT_PROBE_SECONDS", 0.2)
    await commit(factory, machine("h1", "hot"))
    svc, execs = _real_fly(exec_delay=0.25)

    with caplog.at_level(logging.WARNING):
        view = await make_pm(svc, factory).create_session(ttl=300)

    assert view["machine_id"] == "h1"
    assert "fail open" in caplog.text


@pytest.mark.parametrize("status", [500, 429])
async def test_an_exec_error_status_fails_open_through_the_real_service(factory, status, caplog):
    await commit(factory, machine("h1", "hot"))
    svc, execs = _real_fly(exec_delay=0, exec_status=status)

    with caplog.at_level(logging.WARNING):
        view = await make_pm(svc, factory).create_session(ttl=300)

    assert view["machine_id"] == "h1"
    assert len(execs) == 1
    assert "fail open" in caplog.text


async def test_a_lock_timeout_on_the_skip_answers_lock_busy_and_leaves_the_row_starting(
    factory, monkeypatch
):
    from app.db import operations as ops

    class LockNotAvailable(Exception):
        sqlstate = "55P03"

    real = ops.transition_machine

    async def busy(db, machine_id, to_state, *args, **kwargs):
        if to_state == "destroy_queue" and kwargs.get("reason") == "hot_not_ready":
            raise LockNotAvailable("canceling statement due to lock timeout")
        return await real(db, machine_id, to_state, *args, **kwargs)

    monkeypatch.setattr(pool_manager.ops, "transition_machine", busy)
    await commit(factory, machine("h1", "hot"), machine("c1", "cold"))
    svc = flow_service()
    svc.browser_override["h1"] = "dead"

    with pytest.raises(pool_manager.LockBusy):
        await make_pm(svc, factory).create_session(ttl=300)

    assert (await row(factory, "h1")).pool == "starting"
    assert (await row(factory, "c1")).pool == "cold"
