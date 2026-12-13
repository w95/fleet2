"""The browser's boot: a machine is ``hot`` or ``assigned`` only once Fly's
``steel_health`` check on it passes.

Seen on real Fly: a machine reads ``started`` about a second after a start
request; its ``steel_health`` check reads ``critical`` until the browser
answers, ``passing`` about 7 seconds after the start event, and ``warning``
("the machine hasn't started") on a stopped machine. Steel listens on IPv4
only, so the control plane cannot ask it over Fly's (IPv6) private network:
starts read Fly's check through the Machines API (``phases.fly_health_probe``)
and accept ``passing`` only when the check was evaluated since the machine's
latest start. The in-process fake (``worker_support.boot_browser``) reports
the check critical for a number of reads after each start, so no test waits
for a boot in real time.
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
    FRESH_PASSING,
    NOT_HEALTHY,
    UNDATED_PASSING,
    BrowserUnhealthy,
    Claim,
    FlyCallFailed,
    NotLeader,
    health_verdict,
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
    """Wrap ``svc.find_machine`` so each read of a machine this mock has
    started (a start's wait for its health check) records, before it is
    answered, the pooled connections checked out at that moment and the
    machine's state and session link as a new transaction sees them, then
    the check's status. Returns the list of ``(machine_id, pool, session_id,
    checked_out, status)``."""
    seen: list[tuple] = []
    answer = svc.find_machine.side_effect

    async def find(machine_id):
        started = any(
            name == "start_machine" and args[:1] == (machine_id,)
            for name, args, _ in svc.mock_calls
        )
        if not started:
            return await answer(machine_id)
        checked_out = engine.pool.checkedout() if engine is not None else None
        stored = await row(factory, machine_id)
        found = await answer(machine_id)
        seen.append((machine_id, stored.pool, stored.session_id, checked_out,
                     phases.check_status(found, "chrome_cdp")))
        return found

    svc.find_machine.side_effect = find
    return seen


# ---------------------------------------------------------------------------
# What a read of the machine says
# ---------------------------------------------------------------------------

# Captured verbatim from real Fly: a started, healthy machine.
# Captured verbatim from real Fly, before the chrome_cdp check existed.
REAL_STEEL_ONLY = {
    "id": "82d4d2ef020108",
    "state": "started",
    "checks": [{"name": "steel_health", "status": "passing",
                "output": "{\"status\":\"ok\"}", "updated_at": "2026-12-13T01:50:19.68Z"}],
    "events": [{"type": "start", "status": "started", "timestamp": 1797126612669},
               {"type": "start", "status": "starting", "timestamp": 1797126611876}],
}
# The same machine with the chrome_cdp check added, passing later (Chromium's
# port opens about 25 seconds after the start).
CDP_PASSING = {"name": "chrome_cdp", "status": "passing", "output": "",
               "updated_at": "2026-12-13T01:50:39.12Z"}
REAL_STARTED = {**REAL_STEEL_ONLY, "checks": REAL_STEEL_ONLY["checks"] + [CDP_PASSING]}


def with_check(status="passing", updated_at="2026-12-13T01:50:19.68Z", **fields):
    """Both checks with ``status`` and ``updated_at``."""
    out = {**REAL_STARTED, **fields}
    out["checks"] = [
        {**c, "status": status, "updated_at": updated_at} for c in REAL_STARTED["checks"]
    ]
    return out


def with_cdp(**cdp):
    """steel_health as captured (passing, fresh), chrome_cdp changed."""
    return {**REAL_STARTED, "checks": [REAL_STEEL_ONLY["checks"][0], {**CDP_PASSING, **cdp}]}


def test_both_checks_passing_and_fresh_is_freshly_passing():
    assert health_verdict(REAL_STARTED) == FRESH_PASSING


def test_steel_health_alone_is_never_ready():
    """The real capture: /v1/health answers before Chromium is launched, so
    a machine without the chrome_cdp check is never ready through the gate,
    however fresh its steel_health."""
    assert health_verdict(REAL_STEEL_ONLY) == NOT_HEALTHY
    assert phases.lacks_cdp_check(REAL_STEEL_ONLY)
    assert not phases.lacks_cdp_check(REAL_STARTED)


@pytest.mark.parametrize(
    "cdp",
    [{"status": "critical"}, {"status": "warning"},
     {"updated_at": "2026-12-13T01:50:10Z"}],  # stale: before the start
    ids=["cdp-critical", "cdp-warning", "cdp-stale"],
)
def test_one_check_passing_is_not_enough(cdp):
    assert health_verdict(with_cdp(**cdp)) == NOT_HEALTHY


def test_a_stale_cdp_with_no_readable_steel_time_is_still_stale():
    machine = with_cdp(updated_at="2026-12-13T01:50:10Z")
    machine["checks"][0] = {**machine["checks"][0], "updated_at": "garbage"}
    assert health_verdict(machine) == NOT_HEALTHY


def test_a_passing_check_from_before_the_start_is_stale():
    # Evaluated at 01:50:10, before the start event at 01:50:12.669.
    assert health_verdict(with_check(updated_at="2026-12-13T01:50:10Z")) == NOT_HEALTHY


def test_a_check_evaluated_at_the_start_instant_counts():
    assert health_verdict(with_check(updated_at="2026-12-13T01:50:12.669Z")) == FRESH_PASSING


def test_the_latest_started_event_is_the_one_compared():
    later = with_check(updated_at="2026-12-13T01:50:19.68Z")
    later["events"] = [
        {"type": "start", "status": "started", "timestamp": 1797126612669},
        {"type": "start", "status": "started", "timestamp": 1797126700000},  # a later start
    ]
    assert health_verdict(later) == NOT_HEALTHY


@pytest.mark.parametrize(
    "machine",
    [
        with_check("critical"),
        with_check("warning"),
        {**REAL_STARTED, "checks": []},
        {k: v for k, v in REAL_STARTED.items() if k != "checks"},
        {**REAL_STARTED, "checks": None},
        {**REAL_STARTED, "checks": "passing"},
        {**REAL_STARTED, "checks": ["passing"]},
        {**REAL_STARTED, "checks": [{"name": "other", "status": "passing"}]},
        {**REAL_STARTED, "checks": [{"status": "passing"}]},
        {**REAL_STARTED, "checks": REAL_STARTED["checks"] * 2},
        {**REAL_STARTED, "checks": [CDP_PASSING]},
        with_check(state="stopped"),
        with_check(state="starting"),
        None,
    ],
    ids=["critical", "warning", "no-checks", "checks-missing", "checks-null",
         "checks-string", "checks-of-strings", "other-check", "unnamed",
         "two-each", "cdp-alone", "stopped", "starting", "404"],
)
def test_anything_else_is_not_healthy(machine):
    assert health_verdict(machine) == NOT_HEALTHY


@pytest.mark.parametrize(
    "machine",
    [
        {k: v for k, v in REAL_STARTED.items() if k != "events"},
        {**REAL_STARTED, "events": []},
        {**REAL_STARTED, "events": [{"type": "start", "status": "started", "timestamp": "x"}]},
        {**REAL_STARTED, "events": [{"type": "launch", "status": "started", "timestamp": 1}]},
        with_check(updated_at="yesterday"),
        with_check(updated_at="2026-12-13T01:50:19"),  # no zone
        with_check(updated_at=None),
    ],
    ids=["no-events", "empty-events", "bad-timestamp", "no-start-event",
         "bad-updated-at", "naive-updated-at", "no-updated-at"],
)
def test_a_passing_check_whose_age_cannot_be_told_is_undated(machine):
    assert health_verdict(machine) == UNDATED_PASSING


# ---------------------------------------------------------------------------
# The probe: one read, and the rule for an undated passing
# ---------------------------------------------------------------------------


def _svc_answering(*answers):
    svc = MagicMock()
    svc.find_machine = AsyncMock(side_effect=list(answers))
    return svc


UNDATED = {k: v for k, v in REAL_STARTED.items() if k != "events"}


async def test_a_fresh_passing_read_is_healthy_at_once():
    probe = phases.fly_health_probe(_svc_answering(REAL_STARTED), "m1")
    assert await probe() is True


async def test_an_undated_passing_needs_two_reads_a_check_interval_after_the_start(monkeypatch):
    monkeypatch.setattr(phases, "STEEL_HEALTH_INTERVAL_SECONDS", 0.2)
    probe = phases.fly_health_probe(_svc_answering(*[UNDATED] * 4), "m1")

    assert await probe() is False  # the first: not two yet
    assert await probe() is False  # two, but too soon after the start
    await asyncio.sleep(0.25)
    assert await probe() is True


async def test_a_failed_or_unhealthy_read_breaks_a_run_of_undated_reads(monkeypatch):
    monkeypatch.setattr(phases, "STEEL_HEALTH_INTERVAL_SECONDS", 0)
    probe = phases.fly_health_probe(
        _svc_answering(UNDATED, RuntimeError("Fly 500"), UNDATED, with_check("critical"),
                       UNDATED, UNDATED),
        "m1",
    )
    assert await probe() is False
    with pytest.raises(RuntimeError):
        await probe()
    assert await probe() is False  # the run began again
    assert await probe() is False  # critical
    assert await probe() is False
    assert await probe() is True


async def test_a_stale_passing_is_not_accepted_however_often_it_is_read(monkeypatch):
    monkeypatch.setattr(phases, "STEEL_HEALTH_INTERVAL_SECONDS", 0)
    stale = with_check(updated_at="2026-12-13T01:50:10Z")
    probe = phases.fly_health_probe(_svc_answering(*[stale] * 5), "m1")
    assert [await probe() for _ in range(5)] == [False] * 5


# ---------------------------------------------------------------------------
# Not hot, not assigned, before the check passes
# ---------------------------------------------------------------------------


async def test_a_warm_up_makes_the_machine_hot_only_once_its_check_passes(factory):
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = 3  # three reads see it critical: the boot
    seen = watch_health_reads(svc, factory)

    assert await replenisher.warm_up(factory, svc) == replenisher.WARMED

    assert [s[1] for s in seen] == ["starting"] * 4
    assert [s[4] for s in seen] == ["critical"] * 3 + ["passing"]
    assert (await row(factory, "m1")).pool == "hot"
    assert await transitions(factory, "m1") == [
        ("cold", "starting", "replenisher_warm"),
        ("starting", "hot", "replenisher_warm"),
    ]


async def test_a_cold_start_assigns_the_machine_only_once_its_check_passes(factory):
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = 2
    seen = watch_health_reads(svc, factory)

    view = await make_pm(svc, factory).create_session(ttl=300)

    assert view["machine_id"] == "m1"
    assert [(s[1], s[2]) for s in seen] == [("starting", None)] * 3
    assert seen[-1][4] == "passing"
    stored = await row(factory, "m1")
    assert (stored.pool, stored.session_id) == ("assigned", view["id"])
    names = [c[0] for c in svc.mock_calls]
    last_read = max(i for i, name in enumerate(names) if name == "find_machine")
    assert names.index("uncordon") > last_read


async def test_an_admin_start_answers_only_once_the_check_passes(factory):
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    svc.browser_boot["m1"] = 2
    seen = watch_health_reads(svc, factory)

    await make_pm(svc, factory).admin_start_machine("m1")

    assert [s[1] for s in seen] == ["starting"] * 3
    assert (await row(factory, "m1")).pool == "hot"


async def test_the_fake_reports_the_shapes_fly_does():
    svc = flow_service()
    stopped = await svc.find_machine("m1")
    assert stopped["state"] == "started"  # never touched: a hot machine
    assert health_verdict(stopped) == FRESH_PASSING
    await svc.start_machine("m2")
    svc.browser_boot["m2"] = 1
    assert phases.check_status(await svc.find_machine("m2"), "chrome_cdp") == "critical"
    assert health_verdict(await svc.find_machine("m2")) == FRESH_PASSING
    await svc.stop_machine("m2")
    after = await svc.find_machine("m2")
    assert after["checks"][0]["status"] == "warning"
    assert after["checks"][0]["output"] == "the machine hasn't started"


# ---------------------------------------------------------------------------
# A check that never passes is a failed start
# ---------------------------------------------------------------------------


async def test_a_warm_up_whose_check_never_passes_fails_within_its_budget(factory, monkeypatch):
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


async def test_a_cold_start_whose_check_never_passes_moves_on_to_the_next_machine(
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


async def test_warm_ups_wait_for_their_checks_together(factory, monkeypatch):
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
    # Every start was sent before any machine's check passed.
    names = [(c[0], c[1][:1]) for c in svc.mock_calls if c[0] in ("start_machine", "find_machine")]
    first_pass = next(i for i, s in enumerate(seen) if s[4] == "passing")
    assert sum(1 for s in seen[:first_pass] if s[4] == "critical") >= 3
    assert svc.start_machine.await_count == 3
    assert len({s[0] for s in seen[:first_pass]}) == 3, names


async def test_one_check_that_never_passes_does_not_stop_the_others(factory, monkeypatch):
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
    answer = svc.find_machine.side_effect

    async def find(machine_id):
        nonlocal most
        found = await answer(machine_id)
        status = phases.check_status(found, "chrome_cdp")
        if status == "critical":
            waiting.add(machine_id)
        elif machine_id in waiting:
            waiting.discard(machine_id)
        most = max(most, len(waiting))
        return found

    svc.find_machine.side_effect = find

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
    # Real Fly: started 1s after the start request, the check passing 7s
    # later, evaluated every 10s (5s timeout). 60s is three times that.
    assert phases.BROWSER_HEALTH_SECONDS == 90
    assert phases.BROWSER_HEALTH_SECONDS >= 3 * (7 + phases.STEEL_HEALTH_INTERVAL_SECONDS)
    assert (
        phases.START_REQUEST_SECONDS
        + phases.START_WAIT_SECONDS
        + phases._WAIT_CLIENT_SLACK_SECONDS
        + phases.BROWSER_HEALTH_SECONDS
        + phases.DEADLINE_MARGIN_SECONDS
        <= phases.STARTING_DEADLINE_SECONDS - 20
    )
    assert phases.deadline_for(states.STARTING) == phases.STARTING_DEADLINE_SECONDS == 180
    for state in (states.PROVISIONING, states.STOPPING, states.DESTROYING):
        assert phases.deadline_for(state) == phases.DEADLINE_SECONDS == 90
    assert phases.BOOT_GRACE_SECONDS == 105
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
    answer = svc.find_machine.side_effect
    reads = []

    async def find(machine_id):
        reads.append(machine_id)
        found = await answer(machine_id)
        if len(reads) == 2:
            switch.lose()
        return found

    svc.find_machine.side_effect = find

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


def test_the_direct_probe_is_gone():
    # Steel listens on IPv4 only; Fly's private network is IPv6.
    from app.services.machine_service import MachineService

    assert not hasattr(MachineService, "browser_healthy")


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


async def test_a_hot_machine_without_the_cdp_check_is_never_handed_out(factory):
    """Created before chrome_cdp existed: steel_health alone vouches for it,
    which does not mean Chromium is up."""
    await commit(factory, machine("h1", "hot"), machine("h2", "hot"))
    svc = flow_service()
    reads = []

    async def find(machine_id):
        reads.append(machine_id)
        if machine_id == reads[0]:
            return {**REAL_STEEL_ONLY, "id": machine_id}
        return fly(machine_id, "started", started_ago=600)

    svc.find_machine.side_effect = find

    view = await make_pm(svc, factory).create_session(ttl=300)

    assert view["machine_id"] != reads[0]
    assert (await row(factory, reads[0])).pool == "destroy_queue"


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
# The settle, and the replenisher's stops
# ---------------------------------------------------------------------------


async def test_the_settle_holds_a_machine_after_both_checks_pass(monkeypatch):
    monkeypatch.setattr(phases, "READY_SETTLE_SECONDS", 0.3)
    svc = MagicMock()
    svc.find_machine = AsyncMock(return_value=REAL_STARTED)
    probe = phases.fly_health_probe(svc, "m1")

    assert await probe() is False  # passing, settling
    await asyncio.sleep(0.15)
    assert await probe() is False
    await asyncio.sleep(0.2)
    assert await probe() is True


async def test_a_read_that_stops_passing_restarts_the_settle(monkeypatch):
    monkeypatch.setattr(phases, "READY_SETTLE_SECONDS", 0.2)
    svc = MagicMock()
    svc.find_machine = AsyncMock(
        side_effect=[REAL_STARTED, with_cdp(status="critical"), REAL_STARTED, REAL_STARTED]
    )
    probe = phases.fly_health_probe(svc, "m1")

    assert await probe() is False
    await asyncio.sleep(0.25)
    assert await probe() is False  # critical: settle lost
    assert await probe() is False  # passing again, settle starts over
    await asyncio.sleep(0.25)
    assert await probe() is True


def test_the_settle_is_about_five_seconds():
    # The constant as shipped, read from the source: conftest zeroes it for
    # the other tests.
    import ast
    import inspect

    tree = ast.parse(inspect.getsource(phases))
    values = {
        t.id: n.value.value
        for n in tree.body if isinstance(n, ast.Assign)
        for t in n.targets if isinstance(t, ast.Name) and isinstance(n.value, ast.Constant)
    }
    assert values["READY_SETTLE_SECONDS"] == 5
    assert phases.REQUIRED_CHECKS == ("steel_health", "chrome_cdp")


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


async def test_a_check_that_never_passes_does_not_stop_the_claiming(factory, monkeypatch):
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
