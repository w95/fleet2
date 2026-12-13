"""The browser's boot: a machine is ``hot`` or ``assigned`` only once its
browser takes a WebSocket.

Seen on real Fly: a machine reads ``started`` about a second after a start
request, Steel answers /v1/health about 7 seconds after it (before it
launches Chromium), and a WebSocket upgrade through Steel works 25 to 28
seconds after the boot. Starts therefore poll a one-time probe, run inside
the machine through Fly's Machines exec API, that makes that upgrade against
Steel on localhost (``MachineService.browser_ready``, ``phases.ready_probe``).
The in-process fake (``worker_support.boot_browser``) answers not ready for
a number of probes after each start, so no test waits for a boot in real
time.
"""

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

from app.db import states
from app.db.models import PoolConfig
from app.services import pool_manager
from app.services.pool_manager import NoMachines, PoolManager
from app.services.proxy_service import ProxyService
from app.workers import phases, replenisher
from app.workers.phases import (
    BrowserUnhealthy,
    Claim,
    FlyCallFailed,
    NotLeader,
)
from tests.leader_support import Switch
from tests.worker_support import (
    ago,
    commit,
    file_engine,
    flow_service,
    fly,
    fly_time,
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


def watch_health_reads(svc, factory, engine=None) -> list[tuple]:
    """Wrap ``svc.browser_ready`` so each readiness probe records, before it
    is answered, the pooled connections checked out at that moment and the
    machine's state and session link as a new transaction sees them, then
    what the probe found (``refused``, ``reset``, ``ready``, ...). Returns
    the list of ``(machine_id, pool, session_id, checked_out, outcome)``."""
    seen: list[tuple] = []
    answer = svc.browser_ready.side_effect

    async def ready(machine_id):
        checked_out = engine.pool.checkedout() if engine is not None else None
        stored = await row(factory, machine_id)
        result = await answer(machine_id)
        seen.append((machine_id, stored.pool, stored.session_id, checked_out,
                     svc.health_reads[-1][1]))
        return result

    svc.browser_ready.side_effect = ready
    return seen


# ---------------------------------------------------------------------------
# The probe
# ---------------------------------------------------------------------------


async def test_the_probe_asks_browser_ready_once_per_call():
    svc = MagicMock()
    svc.browser_ready = AsyncMock(side_effect=[False, True])
    probe = phases.ready_probe(svc, "m1")

    assert await probe() is False
    assert await probe() is True
    assert [c.args for c in svc.browser_ready.await_args_list] == [("m1",), ("m1",)]


async def test_no_settle_follows_a_ready_answer():
    """The probe completed the very upgrade a session's WebSocket makes: the
    first ready answer is enough."""
    svc = MagicMock()
    svc.browser_ready = AsyncMock(return_value=True)
    end = asyncio.get_running_loop().time() + 10

    assert await phases.wait_until_healthy(phases.ready_probe(svc, "m1"), end) is True
    svc.browser_ready.assert_awaited_once()


# ---------------------------------------------------------------------------
# Not hot, not assigned, before the browser is ready
# ---------------------------------------------------------------------------


async def test_a_warm_up_makes_the_machine_hot_only_once_its_browser_is_ready(factory):
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = 3  # three probes see it not ready: the boot
    seen = watch_health_reads(svc, factory)

    assert await replenisher.warm_up(factory, svc) == replenisher.WARMED

    assert [s[1] for s in seen] == ["starting"] * 4
    assert [s[4] for s in seen] == ["refused", "reset", "reset", "ready"]
    assert (await row(factory, "m1")).pool == "hot"
    assert await transitions(factory, "m1") == [
        ("cold", "starting", "replenisher_warm"),
        ("starting", "hot", "replenisher_warm"),
    ]


async def test_a_cold_start_assigns_the_machine_only_once_its_browser_is_ready(factory):
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = 2
    seen = watch_health_reads(svc, factory)

    view = await make_pm(svc, factory).create_session(ttl=300)

    assert view["machine_id"] == "m1"
    assert [(s[1], s[2]) for s in seen] == [("starting", None)] * 3
    assert seen[-1][4] == "ready"
    stored = await row(factory, "m1")
    assert (stored.pool, stored.session_id) == ("assigned", view["id"])
    names = [c[0] for c in svc.mock_calls]
    last_read = max(i for i, name in enumerate(names) if name == "browser_ready")
    assert names.index("uncordon") > last_read


async def test_an_admin_start_answers_only_once_the_browser_is_ready(factory):
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = 2
    seen = watch_health_reads(svc, factory)

    await make_pm(svc, factory).admin_start_machine("m1")

    assert [s[1] for s in seen] == ["starting"] * 3
    assert (await row(factory, "m1")).pool == "hot"


async def test_the_fake_boots_as_real_fly_did():
    svc = flow_service()
    # Never started or stopped through the mock: a hot machine, booted long ago.
    assert await svc.browser_ready("m0") is True
    svc.browser_boot["m1"] = 2
    await svc.start_machine("m1")
    assert [await svc.browser_ready("m1") for _ in range(3)] == [False, False, True]
    assert [r[1] for r in svc.health_reads[-3:]] == ["refused", "reset", "ready"]
    # Steel's liveness check reads passing meanwhile: not a readiness signal.
    assert phases.steel_health_status(await svc.find_machine("m1")) == "passing"
    await svc.stop_machine("m1")
    assert await svc.browser_ready("m1") is False
    stopped = await svc.find_machine("m1")
    assert stopped["checks"][0]["status"] == "warning"
    assert stopped["checks"][0]["output"] == "the machine hasn't started"


# ---------------------------------------------------------------------------
# A check that never passes is a failed start
# ---------------------------------------------------------------------------


async def test_a_warm_up_whose_browser_is_never_ready_fails_within_its_budget(factory, monkeypatch):
    monkeypatch.setattr(phases, "BROWSER_HEALTH_SECONDS", 0.3)
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = None  # never
    loop = asyncio.get_running_loop()
    began = loop.time()

    with pytest.raises(BrowserUnhealthy):
        await replenisher.warm_up(factory, svc)

    assert loop.time() - began < 2
    assert (await row(factory, "m1")).pool == "starting"
    assert await transitions(factory, "m1") == [("cold", "starting", "replenisher_warm")]


async def test_a_cold_start_whose_browser_is_never_ready_moves_on_to_the_next_machine(
    factory, monkeypatch
):
    monkeypatch.setattr(phases, "BROWSER_HEALTH_SECONDS", 0.3)
    await commit(factory, machine("m1", "cold"), machine("m2", "cold"))
    svc = flow_service()
    first: list[str] = []

    async def start(machine_id):
        if not first:
            first.append(machine_id)
            svc.browser_boot[machine_id] = None

    svc.start_machine.side_effect = start

    view = await make_pm(svc, factory).create_session(ttl=300)

    other = ({"m1", "m2"} - set(first)).pop()
    assert view["machine_id"] == other
    assert (await row(factory, first[0])).pool == "starting"
    assert (await row(factory, other)).pool == "assigned"


async def test_after_a_slow_cold_failure_the_request_answers_no_machines(factory, monkeypatch):
    """The budgets in small: the health wait runs to its whole bound, which
    leaves less than a cold start's budget, so the request answers 503 and
    the second cold machine is never started (the behaviour the deadline
    arithmetic promises; the first machine stays starting)."""
    for name, value in (
        ("HOT_ATTEMPT_SECONDS", 0.1), ("COLD_ATTEMPT_SECONDS", 0.8),
        ("REGISTRATION_SECONDS", 0.1), ("CREATE_DEADLINE_SECONDS", 1.2),
    ):
        monkeypatch.setattr(pool_manager, name, value)
    monkeypatch.setattr(phases, "BROWSER_HEALTH_SECONDS", 0.6)
    await commit(factory, machine("m1", "cold"), machine("m2", "cold"))
    svc = flow_service()
    svc.browser_boot.update(m1=None, m2=None)
    loop = asyncio.get_running_loop()
    began = loop.time()

    with pytest.raises(NoMachines):
        await make_pm(svc, factory).create_session(ttl=300)

    took = loop.time() - began
    assert 0.6 <= took < 1.2, took  # the whole health bound, inside the deadline
    svc.start_machine.assert_awaited_once()
    (started,) = [c.args[0] for c in svc.start_machine.await_args_list]
    other = ({"m1", "m2"} - {started}).pop()
    assert (await row(factory, started)).pool == "starting"
    assert (await row(factory, other)).pool == "cold"


async def test_the_health_wait_ends_with_the_claims_window(factory, monkeypatch):
    """Seven seconds to the starting deadline, less the 5-second margin: the
    health wait ends with the window, not after its own 60 seconds. (No
    slack kept for the wait's HTTP client, so a 2-second window still holds
    the wait.)"""
    monkeypatch.setattr(phases, "_WAIT_CLIENT_SLACK_SECONDS", 0)
    await commit(
        factory,
        machine("m1", "starting", generation=1,
                state_changed_at=ago(phases.STARTING_DEADLINE_SECONDS - 7)),
    )
    svc = flow_service()
    svc.browser_boot["m1"] = None
    loop = asyncio.get_running_loop()
    began = loop.time()

    with pytest.raises(BrowserUnhealthy):
        await phases.start_and_wait(factory, svc, Claim("m1", states.STARTING, 1))

    assert loop.time() - began < 4


# ---------------------------------------------------------------------------
# Warm-ups run together
# ---------------------------------------------------------------------------


async def test_warm_ups_wait_for_their_browsers_together(factory, monkeypatch):
    monkeypatch.setattr(replenisher, "RATE_LIMIT_SECONDS", 0)
    await commit(
        factory,
        PoolConfig(id=1, desired_pool_size=3, warm_pool_min=3, max_burst_size=5),
        *(machine(f"c{i}", "cold") for i in range(3)),
    )
    svc = flow_service()
    for i in range(3):
        svc.browser_boot[f"c{i}"] = 4
    seen = watch_health_reads(svc, factory)

    await replenisher.run_once(svc, factory)

    assert {r.pool for r in [await row(factory, f"c{i}") for i in range(3)]} == {"hot"}
    # Every start was sent before any machine's browser was ready.
    names = [(c[0], c[1][:1]) for c in svc.mock_calls if c[0] in ("start_machine", "browser_ready")]
    first_pass = next(i for i, s in enumerate(seen) if s[4] == "ready")
    assert sum(1 for s in seen[:first_pass] if s[4] != "ready") >= 3
    assert svc.start_machine.await_count == 3
    assert len({s[0] for s in seen[:first_pass]}) == 3, names


async def test_one_browser_never_ready_does_not_stop_the_others(factory, monkeypatch):
    monkeypatch.setattr(replenisher, "RATE_LIMIT_SECONDS", 0)
    monkeypatch.setattr(phases, "BROWSER_HEALTH_SECONDS", 0.5)
    await commit(
        factory,
        PoolConfig(id=1, desired_pool_size=3, warm_pool_min=3, max_burst_size=5),
        *(machine(f"c{i}", "cold") for i in range(3)),
    )
    svc = flow_service()
    first: list[str] = []

    async def start(machine_id):
        if not first:
            first.append(machine_id)
            svc.browser_boot[machine_id] = None  # the first never passes

    svc.start_machine.side_effect = start
    loop = asyncio.get_running_loop()
    began = loop.time()

    await replenisher.run_once(svc, factory)

    assert loop.time() - began < 2  # one health budget, not three
    pools = {f"c{i}": (await row(factory, f"c{i}")).pool for i in range(3)}
    assert pools.pop(first[0]) == "starting"
    assert set(pools.values()) == {"hot"}


async def test_no_more_than_warm_concurrency_at_once(factory, monkeypatch):
    monkeypatch.setattr(replenisher, "RATE_LIMIT_SECONDS", 0)
    monkeypatch.setattr(replenisher, "WARM_CONCURRENCY", 2)
    await commit(
        factory,
        PoolConfig(id=1, desired_pool_size=4, warm_pool_min=4, max_burst_size=5),
        *(machine(f"c{i}", "cold") for i in range(4)),
    )
    svc = flow_service()
    for i in range(4):
        svc.browser_boot[f"c{i}"] = 2
    waiting: set[str] = set()
    most = 0
    answer = svc.browser_ready.side_effect

    async def ready(machine_id):
        nonlocal most
        result = await answer(machine_id)
        if result:
            waiting.discard(machine_id)
        else:
            waiting.add(machine_id)
        most = max(most, len(waiting))
        return result

    svc.browser_ready.side_effect = ready

    await replenisher.run_once(svc, factory)

    assert svc.start_machine.await_count == 4
    assert most == 2


def test_warm_concurrency_is_about_five():
    assert replenisher.WARM_CONCURRENCY == 5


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
    "failure", [RuntimeError("Fly answered 500"), "maybe", None],
    ids=["raises", "not-a-bool", "none"],
)
async def test_anything_but_a_healthy_answer_is_not_healthy(monkeypatch, failure):
    monkeypatch.setattr(phases, "BROWSER_HEALTH_SECONDS", 0.1)

    async def probe():
        if isinstance(failure, Exception):
            raise failure
        return failure

    end = asyncio.get_running_loop().time() + 10
    assert await phases.wait_until_healthy(probe, end) is False


async def test_a_read_that_hangs_is_cut_off_and_the_next_one_counts(monkeypatch):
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


def test_the_budgets_add_up():
    # Real Fly: the upgrade worked 25 to 28 seconds after the boot; 60s is
    # about twice that.
    assert phases.BROWSER_HEALTH_SECONDS == 60
    assert phases.BROWSER_HEALTH_SECONDS >= 2 * 28
    assert (
        phases.START_REQUEST_SECONDS
        + phases.START_WAIT_SECONDS
        + phases._WAIT_CLIENT_SLACK_SECONDS
        + phases.BROWSER_HEALTH_SECONDS
        + phases.DEADLINE_MARGIN_SECONDS
        + 20
        == phases.STARTING_DEADLINE_SECONDS
        == 150
    )
    assert phases.deadline_for(states.STARTING) == 150
    for state in (states.PROVISIONING, states.STOPPING, states.DESTROYING):
        assert phases.deadline_for(state) == phases.DEADLINE_SECONDS == 90
    assert phases.BOOT_GRACE_SECONDS == 60 + 10 + 5 == 75
    assert phases.BROWSER_HEALTH_PROBE_SECONDS <= phases.CONFIRM_READ_SECONDS


# ---------------------------------------------------------------------------
# No connection held, leadership
# ---------------------------------------------------------------------------


async def test_no_pooled_connection_is_held_during_the_health_wait(engine, factory):
    await commit(factory, machine("m1", "cold"), machine("m2", "cold"))
    svc = flow_service()
    svc.browser_boot.update(m1=2, m2=2)
    seen = watch_health_reads(svc, factory, engine)

    # A session's cold start first (with a hot machine it would take that),
    # then a warm-up of the other machine.
    await make_pm(svc, factory).create_session(ttl=300)
    assert await replenisher.warm_up(factory, svc) == replenisher.WARMED

    assert len(seen) == 6
    assert {s[3] for s in seen} == {0}


async def test_a_leader_that_loses_the_lease_stops_polling(factory):
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = None
    switch = Switch()
    answer = svc.browser_ready.side_effect
    reads = []

    async def ready(machine_id):
        reads.append(machine_id)
        result = await answer(machine_id)
        if len(reads) == 2:
            switch.lose()
        return result

    svc.browser_ready.side_effect = ready

    with pytest.raises(NotLeader):
        await replenisher.warm_up(factory, svc, is_leader=switch)

    assert len(reads) == 2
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


def test_an_unhealthy_browser_is_a_failed_start():
    assert issubclass(BrowserUnhealthy, FlyCallFailed)


def test_the_rejected_signals_are_gone():
    # The direct 6PN probe (Steel listens on IPv4 only) and the chrome_cdp
    # check (no permanent check on a route that touches pages).
    from app.services import machine_service
    from app.services.machine_service import MachineService

    assert not hasattr(MachineService, "browser_healthy")
    assert not hasattr(phases, "REQUIRED_CHECKS")
    assert not hasattr(machine_service, "CHROME_CDP_PATH")


# ---------------------------------------------------------------------------
# A session's hot claim skips a machine whose browser has died
# ---------------------------------------------------------------------------


def _hot_read(machine_id, *, status, started_ago):
    entry = fly(machine_id, "started", critical=status == "critical", started_ago=started_ago)
    entry["checks"][0]["status"] = status
    return entry


@pytest.mark.parametrize(
    "status, started_ago, skipped",
    [
        ("critical", 600, True),
        ("critical", 10, False),  # inside the grace: still booting
        ("critical", None, False),  # no start event: cannot tell
        ("passing", 600, False),
        ("warning", 600, False),
    ],
    ids=["dead", "booting", "undated", "passing", "warning"],
)
async def test_a_hot_machine_whose_check_is_critical_past_the_grace_is_skipped(
    factory, status, started_ago, skipped
):
    await commit(factory, machine("h1", "hot"), machine("h2", "hot"))
    svc = flow_service()
    reads = []

    async def find(machine_id):
        reads.append(machine_id)
        if machine_id == reads[0]:
            return _hot_read(machine_id, status=status, started_ago=started_ago)
        return fly(machine_id, "started", started_ago=600)

    svc.find_machine.side_effect = find

    view = await make_pm(svc, factory).create_session(ttl=300)

    first = reads[0]
    if skipped:
        # Not handed out: queued for destroy at once (the read proves it),
        # guarded on the claim, and the next hot machine is tried.
        assert view["machine_id"] != first
        assert (await row(factory, first)).pool == "destroy_queue"
        assert (await transitions(factory, first))[-1] == (
            "starting", "destroy_queue", "health_check_failed"
        )
        assert len(reads) == 2
    else:
        assert view["machine_id"] == first
        assert reads == [first]
    svc.start_machine.assert_not_called()


def test_the_hot_claims_rule_uses_flys_start_and_this_hosts_clock():
    now = time.time()
    dead = {"state": "started", "checks": [{"name": "steel_health", "status": "critical",
                                            "updated_at": fly_time(now)}],
            "events": [{"type": "start", "status": "started",
                        "timestamp": int((now - phases.BOOT_GRACE_SECONDS - 1) * 1000)}]}
    assert pool_manager._unhealthy_past_grace(dead)
    dead["events"][0]["timestamp"] = int((now - phases.BOOT_GRACE_SECONDS + 5) * 1000)
    assert not pool_manager._unhealthy_past_grace(dead)


async def test_a_skip_that_lost_its_claim_writes_nothing(factory, monkeypatch):
    """The skip's write is guarded on the claim's generation."""
    from sqlalchemy import update
    from app.db.models import Machine

    await commit(factory, machine("h1", "hot"))
    svc = flow_service()

    async def find(machine_id):
        # Someone else moves the machine on while it is read.
        async with factory() as db:
            await db.execute(update(Machine).values(generation=Machine.generation + 5))
            await db.commit()
        return _hot_read(machine_id, status="critical", started_ago=600)

    svc.find_machine.side_effect = find
    pm = make_pm(svc, factory)

    with pytest.raises(NoMachines):
        await pm.create_session(ttl=300)

    assert (await row(factory, "h1")).pool == "starting"


def test_skip_hot_has_its_docstring():
    assert "destroy_queue" in (PoolManager._skip_hot.__doc__ or "")


# ---------------------------------------------------------------------------
# The replenisher's stops and cancellation
# ---------------------------------------------------------------------------


async def test_a_fast_failing_start_stops_the_claiming(factory, monkeypatch):
    """Fly answers 500 to every start: one machine is claimed, not
    max_burst, so an outage strands one machine in starting, not five."""
    monkeypatch.setattr(replenisher, "RATE_LIMIT_SECONDS", 0.2)
    await commit(
        factory,
        PoolConfig(id=1, desired_pool_size=5, warm_pool_min=5, max_burst_size=5),
        *(machine(f"c{i}", "cold") for i in range(5)),
    )
    svc = flow_service()
    svc.start_machine.side_effect = RuntimeError("Fly answered 500")

    await replenisher.run_once(svc, factory)

    assert svc.start_machine.await_count == 1
    pools = sorted([(await row(factory, f"c{i}")).pool for i in range(5)])
    assert pools == ["cold"] * 4 + ["starting"]


async def test_a_browser_never_ready_does_not_stop_the_claiming(factory, monkeypatch):
    monkeypatch.setattr(replenisher, "RATE_LIMIT_SECONDS", 0.05)
    monkeypatch.setattr(phases, "BROWSER_HEALTH_SECONDS", 0.02)
    await commit(
        factory,
        PoolConfig(id=1, desired_pool_size=3, warm_pool_min=3, max_burst_size=5),
        *(machine(f"c{i}", "cold") for i in range(3)),
    )
    svc = flow_service()
    for i in range(3):
        svc.browser_boot[f"c{i}"] = None

    await replenisher.run_once(svc, factory)

    assert svc.start_machine.await_count == 3


async def test_cancelling_a_cycle_cancels_its_warm_ups(factory, monkeypatch):
    """Shutdown cancels the cycle while warm-ups wait for their checks:
    they are cancelled at once, and nothing is committed afterwards."""
    monkeypatch.setattr(replenisher, "RATE_LIMIT_SECONDS", 0)
    await commit(
        factory,
        PoolConfig(id=1, desired_pool_size=2, warm_pool_min=2, max_burst_size=5),
        machine("c0", "cold"), machine("c1", "cold"),
    )
    svc = flow_service()
    svc.browser_boot.update(c0=None, c1=None)  # they wait the whole budget

    cycle = asyncio.create_task(replenisher.run_once(svc, factory))
    for _ in range(200):
        await asyncio.sleep(0.01)
        if svc.start_machine.await_count == 2 and len(svc.health_reads) >= 2:
            break
    assert svc.start_machine.await_count == 2
    loop = asyncio.get_running_loop()
    began = loop.time()
    cycle.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cycle
    assert loop.time() - began < 1

    reads = len(svc.health_reads)
    await asyncio.sleep(0.3)
    assert len(svc.health_reads) == reads  # nobody reads Fly any more
    for name in ("c0", "c1"):
        stored = await row(factory, name)
        assert stored.pool == "starting"  # never made hot afterwards
    assert all(t.get_coro().__name__ != "_warm_claimed" or t.done()
               for t in asyncio.all_tasks())


async def test_the_gate_polls_again_on_an_unknown_answer(factory):
    """Fly did not answer the question (a 500, a 429, a body in another
    shape): the gate polls again within its budget, as on not ready."""
    from app.services.machine_service import ReadinessUnknown

    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_ready = AsyncMock(
        side_effect=[ReadinessUnknown("exec answered 500"), ReadinessUnknown("exec answered 429"),
                     False, True]
    )

    assert await replenisher.warm_up(factory, svc) == replenisher.WARMED
    assert svc.browser_ready.await_count == 4
    assert (await row(factory, "m1")).pool == "hot"
