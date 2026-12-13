"""The browser's boot: a machine is ``hot`` or ``assigned`` only once its
browser answers its health check.

Seen on the first deploy to real Fly: Fly reports a machine ``started`` about
a second after a start request, but Steel inside it answers ``/v1/health``
only 25 to 30 seconds later. Machines used to become ``hot`` (warm-up) or
``assigned`` (a session's cold start) as soon as Fly said ``started``, so a
session pointed at a browser that was not listening yet. Starts now wait for
the browser (``phases.wait_until_healthy``); these tests fail without that
wait. The fake browser here boots over a number of probes
(``worker_support.boot_browser``), so no test waits for it in real time.
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import pytest_asyncio

from app.config import settings
from app.db import states
from app.services.machine_service import MachineService
from app.services.pool_manager import NoMachines, PoolManager
from app.services.proxy_service import ProxyService
from app.workers import phases, replenisher
from app.workers.phases import BrowserUnhealthy, Claim, FlyCallFailed, NotLeader
from tests.leader_support import Switch
from tests.worker_support import (
    ago,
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
    engine = await file_engine(tmp_path / "boot.db")
    yield engine
    await engine.dispose()


@pytest.fixture
def factory(engine):
    return sessions_for(engine)


def make_pm(svc, factory) -> PoolManager:
    return PoolManager(svc, MagicMock(), ProxyService(svc), session_factory=factory)


def watch_probes(svc, factory, engine=None) -> list[tuple]:
    """Wrap ``svc.browser_healthy`` so each probe records, before it is
    answered, the pooled connections checked out at that moment and the
    probed machine's state and session link as a new transaction sees them.
    Returns the list it appends ``(pool, session_id, checked_out, healthy)``
    to."""
    seen: list[tuple] = []
    answer = svc.browser_healthy.side_effect

    async def probe(machine_id, ip):
        checked_out = engine.pool.checkedout() if engine is not None else None
        stored = await row(factory, machine_id)
        healthy = await answer(machine_id, ip)
        seen.append((stored.pool, stored.session_id, checked_out, healthy))
        return healthy

    svc.browser_healthy.side_effect = probe
    return seen


# ---------------------------------------------------------------------------
# Not hot, not assigned, before the browser answers
# ---------------------------------------------------------------------------


async def test_a_warm_up_makes_the_machine_hot_only_once_its_browser_answers(factory):
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = 3  # three probes fail first: the boot
    seen = watch_probes(svc, factory)

    assert await replenisher.warm_up(factory, svc) == replenisher.WARMED

    # Every probe, the answering one included, found the machine starting.
    assert [s[0] for s in seen] == ["starting"] * 4
    assert [s[3] for s in seen] == [False, False, False, True]
    assert (await row(factory, "m1")).pool == "hot"
    assert await transitions(factory, "m1") == [
        ("cold", "starting", "replenisher_warm"),
        ("starting", "hot", "replenisher_warm"),
    ]
    # Probed at the address the row holds.
    assert {call.args for call in svc.browser_healthy.await_args_list} == {("m1", "fdaa::1")}


async def test_a_cold_start_assigns_the_machine_only_once_its_browser_answers(factory):
    """A session created through a cold start points at a browser that is
    already listening: the session is committed only after the probe that
    answered, and the machine is made routable after that."""
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = 2
    seen = watch_probes(svc, factory)

    view = await make_pm(svc, factory).create_session(ttl=300)

    assert view["machine_id"] == "m1"
    assert [(s[0], s[1]) for s in seen] == [("starting", None)] * 3
    assert seen[-1][3] is True
    stored = await row(factory, "m1")
    assert (stored.pool, stored.session_id) == ("assigned", view["id"])
    names = [c[0] for c in svc.mock_calls]
    assert names.index("uncordon") > max(
        i for i, name in enumerate(names) if name == "browser_healthy"
    )


async def test_an_admin_start_answers_only_once_the_browser_answers(factory):
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = 2
    seen = watch_probes(svc, factory)

    await make_pm(svc, factory).admin_start_machine("m1")

    assert [s[0] for s in seen] == ["starting"] * 3
    assert (await row(factory, "m1")).pool == "hot"


async def test_a_stopped_browser_is_not_healthy_until_started_again():
    """The fake's notion of a boot: no browser answers on a machine that was
    never started, or was stopped since."""
    svc = flow_service()
    assert await svc.browser_healthy("m1", "fdaa::1") is False
    await svc.start_machine("m1")
    assert await svc.browser_healthy("m1", "fdaa::1") is True
    await svc.stop_machine("m1")
    assert await svc.browser_healthy("m1", "fdaa::1") is False


# ---------------------------------------------------------------------------
# A browser that never answers is a failed start
# ---------------------------------------------------------------------------


async def test_a_warm_up_whose_browser_never_answers_fails_within_its_budget(
    factory, monkeypatch
):
    monkeypatch.setattr(phases, "BROWSER_HEALTH_SECONDS", 0.3)
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = None  # never
    loop = asyncio.get_running_loop()
    began = loop.time()

    with pytest.raises(BrowserUnhealthy):
        await replenisher.warm_up(factory, svc)

    assert loop.time() - began < 2
    assert svc.browser_healthy.await_count > 1
    # Left starting, as a failed start is: the dead watcher decides past the
    # starting deadline, from Fly's own check.
    assert (await row(factory, "m1")).pool == "starting"
    assert await transitions(factory, "m1") == [("cold", "starting", "replenisher_warm")]


async def test_the_replenisher_gives_up_on_a_browser_that_never_answers(
    factory, monkeypatch, caplog
):
    """A failed warm-up ends the cycle's warming: the next cold machine is
    not started this cycle, and the stuck one counts as warm (starting)."""
    monkeypatch.setattr(phases, "BROWSER_HEALTH_SECONDS", 0.3)
    monkeypatch.setattr(replenisher, "RATE_LIMIT_SECONDS", 0)
    from app.db.models import PoolConfig

    await commit(
        factory,
        PoolConfig(id=1, desired_pool_size=2, warm_pool_min=2, max_burst_size=2),
        machine("m1", "cold"),
        machine("m2", "cold"),
    )
    svc = flow_service()
    svc.browser_boot["m1"] = None
    svc.browser_boot["m2"] = None

    await replenisher.run_once(svc, factory)

    started = [c.args[0] for c in svc.start_machine.await_args_list]
    assert len(started) == 1
    assert (await row(factory, started[0])).pool == "starting"
    assert "did not answer its health check" in caplog.text


async def test_a_cold_start_whose_browser_never_answers_moves_on_to_the_next_machine(
    factory, monkeypatch
):
    monkeypatch.setattr(phases, "BROWSER_HEALTH_SECONDS", 0.3)
    await commit(factory, machine("m1", "cold"), machine("m2", "cold"))
    svc = flow_service()
    first: list[str] = []

    async def start(machine_id):
        # Only the first machine claimed never answers.
        if not first:
            first.append(machine_id)
            svc.browser_boot[machine_id] = None

    svc.start_machine.side_effect = start

    view = await make_pm(svc, factory).create_session(ttl=300)

    other = ({"m1", "m2"} - set(first)).pop()
    assert view["machine_id"] == other
    assert (await row(factory, first[0])).pool == "starting"
    assert (await row(factory, other)).pool == "assigned"


async def test_a_cold_start_with_no_other_machine_answers_no_machines(factory, monkeypatch):
    monkeypatch.setattr(phases, "BROWSER_HEALTH_SECONDS", 0.3)
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = None

    with pytest.raises(NoMachines):
        await make_pm(svc, factory).create_session(ttl=300)

    assert (await row(factory, "m1")).pool == "starting"
    svc.uncordon.assert_not_called()


async def test_the_health_wait_ends_with_the_claims_window(factory, monkeypatch):
    """Seven seconds to the starting deadline, less the 5-second margin: the
    health wait ends with the window, not after its own 60 seconds. (No
    slack kept for the wait's HTTP client, so a 2-second window still holds
    the wait.)"""
    monkeypatch.setattr(phases, "_WAIT_CLIENT_SLACK_SECONDS", 0)
    await commit(
        factory,
        machine(
            "m1", "starting", generation=1,
            state_changed_at=ago(phases.STARTING_DEADLINE_SECONDS - 7),
        ),
    )
    svc = flow_service()
    svc.browser_boot["m1"] = None
    loop = asyncio.get_running_loop()
    began = loop.time()

    with pytest.raises(BrowserUnhealthy):
        await phases.start_and_wait(
            factory, svc, Claim("m1", states.STARTING, 1), ip="fdaa::1"
        )

    assert loop.time() - began < 4


# ---------------------------------------------------------------------------
# The health wait itself
# ---------------------------------------------------------------------------


async def test_wait_until_healthy_probes_until_an_answer():
    answers = iter([False, False, True])
    probe = AsyncMock(side_effect=lambda: next(answers))
    end = asyncio.get_running_loop().time() + 10

    assert await phases.wait_until_healthy(probe, end) is True
    assert probe.await_count == 3


@pytest.mark.parametrize(
    "failure",
    [RuntimeError("connection refused"), httpx.ConnectError("refused"), "maybe", None],
    ids=["raises", "connect-error", "not-a-bool", "none"],
)
async def test_anything_but_a_healthy_answer_is_not_healthy(monkeypatch, failure):
    monkeypatch.setattr(phases, "BROWSER_HEALTH_SECONDS", 0.1)

    async def probe():
        if isinstance(failure, Exception):
            raise failure
        return failure

    end = asyncio.get_running_loop().time() + 10
    assert await phases.wait_until_healthy(probe, end) is False


async def test_a_probe_that_hangs_is_cut_off_and_the_next_one_counts(monkeypatch):
    monkeypatch.setattr(phases, "BROWSER_HEALTH_PROBE_SECONDS", 0.05)
    calls = []

    async def probe():
        calls.append(1)
        if len(calls) == 1:
            await asyncio.sleep(60)
        return True

    end = asyncio.get_running_loop().time() + 10
    assert await asyncio.wait_for(phases.wait_until_healthy(probe, end), 2) is True
    assert len(calls) == 2


async def test_the_health_wait_is_bounded_by_its_budget(monkeypatch):
    monkeypatch.setattr(phases, "BROWSER_HEALTH_SECONDS", 0.2)
    loop = asyncio.get_running_loop()
    began = loop.time()

    assert await phases.wait_until_healthy(AsyncMock(return_value=False), began + 60) is False
    assert loop.time() - began < 1


def test_the_budgets_add_up():
    # A health wait with real margin over the 25-30s boot seen on real Fly.
    assert phases.BROWSER_HEALTH_SECONDS == 60
    # The start, its wait and the health wait fit in a starting claim, with
    # 20 seconds to spare.
    assert (
        phases.START_REQUEST_SECONDS
        + phases.START_WAIT_SECONDS
        + phases._WAIT_CLIENT_SLACK_SECONDS
        + phases.BROWSER_HEALTH_SECONDS
        + phases.DEADLINE_MARGIN_SECONDS
        <= phases.STARTING_DEADLINE_SECONDS - 20
    )
    assert phases.deadline_for(states.STARTING) == phases.STARTING_DEADLINE_SECONDS == 150
    for state in (states.PROVISIONING, states.STOPPING, states.DESTROYING):
        assert phases.deadline_for(state) == phases.DEADLINE_SECONDS == 90


# ---------------------------------------------------------------------------
# No connection held, leadership
# ---------------------------------------------------------------------------


async def test_no_pooled_connection_is_held_during_the_health_wait(engine, factory):
    await commit(factory, machine("m1", "cold"), machine("m2", "cold"))
    svc = flow_service()
    svc.browser_boot.update(m1=2, m2=2)
    seen = watch_probes(svc, factory, engine)

    # A session's cold start first (with a hot machine it would take that),
    # then a warm-up of the other machine.
    await make_pm(svc, factory).create_session(ttl=300)
    assert await replenisher.warm_up(factory, svc) == replenisher.WARMED

    assert len(seen) == 6
    # Counted before the probe's own read (watch_probes): nothing is
    # checked out while the flows wait for the browser.
    assert {s[2] for s in seen} == {0}


async def test_a_leader_that_loses_the_lease_stops_polling(factory):
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = None
    switch = Switch()
    answer = svc.browser_healthy.side_effect

    async def probe(machine_id, ip):
        result = await answer(machine_id, ip)
        if svc.browser_healthy.await_count == 2:
            switch.lose()
        return result

    svc.browser_healthy.side_effect = probe

    with pytest.raises(NotLeader):
        await replenisher.warm_up(factory, svc, is_leader=switch)

    assert svc.browser_healthy.await_count == 2
    assert (await row(factory, "m1")).pool == "starting"


async def test_wait_until_healthy_asks_before_each_probe():
    switch = Switch()

    async def lose_then_fail():
        switch.lose()
        return False

    probe = AsyncMock(side_effect=lose_then_fail)
    end = asyncio.get_running_loop().time() + 10

    with pytest.raises(NotLeader):
        await phases.wait_until_healthy(probe, end, is_leader=switch)

    assert probe.await_count == 1


# ---------------------------------------------------------------------------
# The probe
# ---------------------------------------------------------------------------


async def test_a_row_without_an_address_probes_the_one_fly_reports():
    svc = flow_service()
    await svc.start_machine("m1")
    probe = phases.browser_probe(svc, "m1", "")

    assert await probe() is True
    assert await probe() is True
    svc.find_machine.assert_awaited_once_with("m1")  # read once, then kept
    assert svc.browser_healthy.await_args.args == ("m1", "fdaa::1")


async def test_no_address_anywhere_is_not_healthy():
    svc = flow_service()
    svc.find_machine.side_effect = None
    svc.find_machine.return_value = {"id": "m1", "state": "started"}

    assert await phases.browser_probe(svc, "m1", None)() is False
    svc.browser_healthy.assert_not_called()


@pytest.mark.parametrize(
    "ip, host", [("fdaa:0:1::2", "[fdaa:0:1::2]"), ("172.18.0.5", "172.18.0.5")]
)
@pytest.mark.parametrize("status, healthy", [(200, True), (503, False), (404, False)])
async def test_browser_healthy_asks_the_private_address_directly(
    monkeypatch, ip, host, status, healthy
):
    # Even with the proxy domain set (as on Fly): Fly's proxy routes nothing
    # to a cordoned machine, the private address reaches it anyway.
    monkeypatch.setattr(settings, "browser_proxy_domain", "example.test")
    monkeypatch.setattr(settings, "fly_api_token", "secret-fly-token")
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(status, json={"status": "ok"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        assert await MachineService(client).browser_healthy("m1", ip) is healthy

    (request,) = seen
    assert str(request.url) == f"http://{host}:{settings.steel_port}/v1/health"
    assert request.headers["X-Fleet-Machine-Id"] == "m1"
    # The Fly token never goes to a browser.
    assert "authorization" not in request.headers


async def test_browser_healthy_raises_on_a_refused_connection():
    def handler(request):
        raise httpx.ConnectError("connection refused")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(httpx.ConnectError):
            await MachineService(client).browser_healthy("m1", "fdaa::1")


def test_an_unhealthy_browser_is_a_failed_start():
    # Callers that move on after a failed start (the cold path, the
    # replenisher, the admin start) catch FlyCallFailed: an unhealthy
    # browser must be one.
    assert issubclass(BrowserUnhealthy, FlyCallFailed)
