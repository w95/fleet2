"""Worker gating, unit tier: ``NotLeader`` from each gated helper and worker
step, nothing different with no check given, and each worker loop skipping its
cycle while the process does not lead.

A holder that stalls past its real lease deadline part-way through each worker
path is in tests/pg/test_leadership.py.
"""

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

from app.db import states
from app.db.models import PoolConfig, Session
from app.services import machine_flows
from app.services.pool_manager import PoolManager
from app.services.proxy_service import ProxyService
from app.workers import dead_watcher, destroy_processor, phases, replenisher, ttl_enforcer
from app.workers.phases import Claim, NotLeader
from tests.leader_support import Switch, answers, run_cycles
from tests.worker_support import (
    ago,
    commit,
    events,
    file_engine,
    flow_service,
    fly,
    fly_service,
    machine,
    row,
    session_row,
    sessions_for,
)


def no() -> bool:
    return False


@pytest_asyncio.fixture
async def factory(tmp_path):
    engine = await file_engine(tmp_path / "gating.db")
    yield sessions_for(engine)
    await engine.dispose()


async def claimed(factory, pool="stopping") -> Claim:
    await commit(factory, machine("m1", pool, state_changed_at=ago(1)))
    return Claim("m1", pool, (await row(factory, "m1")).generation)


def expired_session(session_id="s1", machine_id="m1") -> Session:
    now = datetime.utcnow()
    return Session(
        id=session_id, machine_id=machine_id, status="live", ttl=600,
        started_at=now - timedelta(seconds=700),
        expires_at=now - timedelta(seconds=100),
    )


def config(**fields) -> PoolConfig:
    values = dict(
        id=1, desired_pool_size=1, warm_pool_min=0, max_burst_size=5,
        default_region="iad", machine_size="shared-cpu-2x", machine_memory_mb=2048,
        browser_image="test:latest", paused=False,
    )
    values.update(fields)
    return PoolConfig(**values)


def errors(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]


def fly_calls(svc) -> list:
    return list(svc.mock_calls)


# --- The helpers ---


def test_require_leader():
    phases.require_leader(None)
    phases.require_leader(lambda: True)
    with pytest.raises(NotLeader):
        phases.require_leader(no)


async def test_claim_window_asks_after_its_read(factory, monkeypatch):
    claim = await claimed(factory)
    switch = Switch()
    real = phases.claim_time_left

    async def slow_read(*args):
        left = await real(*args)
        switch.lose()
        return left

    monkeypatch.setattr(phases, "claim_time_left", slow_read)

    with pytest.raises(NotLeader):
        await phases.claim_window(factory, claim, 10, is_leader=switch)


async def test_claim_window_raises_not_leader_even_for_a_lost_claim(factory):
    claim = await claimed(factory)
    lost = Claim("m1", claim.state, claim.generation + 1)

    assert await phases.claim_window(factory, lost, 10) is None
    with pytest.raises(NotLeader):
        await phases.claim_window(factory, lost, 10, is_leader=no)


async def test_bounded_fly_sends_nothing_when_not_leader():
    call = AsyncMock()
    end = asyncio.get_running_loop().time() + 10

    with pytest.raises(NotLeader):
        await phases.bounded_fly(end, call, is_leader=no)
    call.assert_not_called()

    await phases.bounded_fly(end, call)
    await phases.bounded_fly(end, call, is_leader=lambda: True)
    assert call.await_count == 2


# False then True: only the check inside the re-check refuses. True then
# False: only the check immediately before the call does.
@pytest.mark.parametrize(
    "given", [(False,), (False, True), (True, False)],
    ids=["not-leader", "at-the-recheck", "before-the-send"],
)
@pytest.mark.parametrize("helper", ["claimed_call", "fly_phase"])
async def test_a_claimed_call_sends_nothing_when_not_leader(factory, helper, given):
    claim = await claimed(factory)
    before = await row(factory, "m1")
    call = AsyncMock()
    is_leader = answers(*given)

    with pytest.raises(NotLeader):
        if helper == "claimed_call":
            await phases.claimed_call(factory, claim, call, is_leader=is_leader)
        else:
            await phases.fly_phase(
                factory, "m1", claim.state, claim.generation, call, is_leader=is_leader
            )

    call.assert_not_called()
    assert await row(factory, "m1") == before


@pytest.mark.parametrize("check", [None, lambda: True], ids=["none", "leader"])
async def test_the_helpers_call_fly_with_no_check_or_while_leading(factory, check):
    claim = await claimed(factory)
    call = AsyncMock()
    svc = flow_service()
    # The poll and the confirmation read a stopped machine, though no stop
    # was sent through this mock.
    svc.find_machine.side_effect = None
    svc.find_machine.return_value = {"id": "m1", "state": "stopped"}
    kwargs = {"is_leader": check}

    assert await phases.claimed_call(factory, claim, call, **kwargs)
    assert await phases.fly_phase(factory, "m1", claim.state, claim.generation, call, **kwargs)
    starter = flow_service()  # its reads show the started machine healthy
    assert await phases.start_and_wait(factory, starter, claim, **kwargs)
    assert (await phases.poll_until_stopped(svc, "m1", 5, **kwargs)).outcome == phases.STOPPED
    assert await phases.confirm(svc, "m1", **kwargs) == {"id": "m1", "state": "stopped"}

    assert call.await_count == 2
    starter.start_machine.assert_awaited_once_with("m1")
    starter.wait_for_state.assert_awaited_once()
    assert starter.find_machine.await_count == 1  # the health check, passing
    assert svc.find_machine.await_count == 2


@pytest.mark.parametrize(
    "given", [(False,), (False, True), (True, False)],
    ids=["not-leader", "at-the-recheck", "before-the-start"],
)
async def test_start_and_wait_sends_nothing_when_not_leader(factory, given):
    claim = await claimed(factory, "starting")
    svc = flow_service()

    with pytest.raises(NotLeader):
        await phases.start_and_wait(factory, svc, claim, is_leader=answers(*given))

    assert fly_calls(svc) == []


async def test_start_and_wait_does_not_wait_once_leadership_is_lost(factory):
    claim = await claimed(factory, "starting")
    svc = flow_service()
    switch = Switch()
    svc.start_machine.side_effect = switch.lose

    with pytest.raises(NotLeader):
        await phases.start_and_wait(factory, svc, claim, is_leader=switch)

    svc.start_machine.assert_awaited_once()
    svc.wait_for_state.assert_not_called()


async def test_a_poll_asks_before_its_first_read():
    svc = flow_service()

    with pytest.raises(NotLeader):
        await phases.poll_until_stopped(svc, "m1", 5, is_leader=no)

    svc.find_machine.assert_not_called()


async def test_a_poll_asks_before_every_read():
    svc = flow_service("started")
    switch = Switch()

    async def find(machine_id):
        if svc.find_machine.await_count == 3:
            switch.lose()
        return {"id": machine_id, "state": "started"}

    svc.find_machine.side_effect = find

    with pytest.raises(NotLeader):
        await phases.poll_until_stopped(svc, "m1", 5, interval=0.001, is_leader=switch)

    assert svc.find_machine.await_count == 3


async def test_confirm_does_not_read_when_not_leader():
    svc = flow_service()

    with pytest.raises(NotLeader):
        await phases.confirm(svc, "m1", is_leader=no)

    svc.find_machine.assert_not_called()


async def test_run_bounded_does_not_report_not_leader_as_a_failure(caplog):
    caplog.set_level(logging.INFO)

    async def stopped():
        raise NotLeader()

    await phases.run_bounded([("m1", stopped)])

    assert errors(caplog) == []
    assert "not the worker leader" in caplog.text


# --- The flows requests share ---


async def test_a_stop_that_loses_leadership_sends_nothing_more_and_stays_stopping(
    factory, caplog
):
    claim = await claimed(factory)
    svc = flow_service()
    switch = Switch()
    svc.cordon.side_effect = switch.lose

    outcome = await machine_flows.stop_claimed(
        factory, svc, claim, reason="ttl", is_leader=switch
    )

    assert outcome == machine_flows.STOPPING
    svc.cordon.assert_awaited_once()
    svc.stop_machine.assert_not_called()
    svc.find_machine.assert_not_called()
    assert (await row(factory, "m1")).pool == "stopping"
    assert errors(caplog) == []


async def test_finish_release_passes_the_check_on(factory):
    claim = await claimed(factory)
    svc = flow_service()
    pm = PoolManager(svc, MagicMock(), ProxyService(svc), session_factory=factory)

    assert await pm.finish_release(claim, "ttl_expired", is_leader=no) == (
        machine_flows.STOPPING
    )
    assert fly_calls(svc) == []

    assert await pm.finish_release(claim, "ttl_expired") == machine_flows.COLD
    svc.stop_machine.assert_awaited_once_with("m1")


async def test_start_claimed_leaves_the_machine_starting(factory):
    claim = await claimed(factory, "starting")
    svc = flow_service()

    with pytest.raises(NotLeader):
        await machine_flows.start_claimed(
            factory, svc, claim, states.HOT, reason="x", is_leader=no
        )

    assert fly_calls(svc) == []
    assert (await row(factory, "m1")).pool == "starting"


# --- The replenisher's steps ---


async def test_a_creation_does_not_create_when_not_leader(factory):
    svc = flow_service()

    with pytest.raises(NotLeader):
        await replenisher.create_machine(factory, svc, "iad", "img:1", is_leader=no)

    assert fly_calls(svc) == []
    assert await events(factory) == []


# The check is asked before the create, in the re-check before the boot wait
# and immediately before the wait is sent.
@pytest.mark.parametrize(
    "given", [(True, False, True), (True, True, False)],
    ids=["at-the-recheck", "before-the-send"],
)
async def test_the_boot_wait_of_a_new_machine_is_not_sent_when_not_leader(factory, given):
    svc = flow_service()

    with pytest.raises(NotLeader):
        await replenisher.create_machine(
            factory, svc, "iad", "img:1", is_leader=answers(*given)
        )

    assert [name for name, _, _ in svc.mock_calls] == ["create_machine"]
    assert (await row(factory, "m_new")).pool == "provisioning"


async def test_a_warm_up_claims_nothing_when_not_leader(factory):
    await commit(factory, machine("m1", "cold"))
    before = await row(factory, "m1")
    svc = flow_service()

    with pytest.raises(NotLeader):
        await replenisher.warm_up(factory, svc, is_leader=no)

    assert await row(factory, "m1") == before
    assert fly_calls(svc) == []


async def test_the_replenisher_cycle_stops_at_a_creation_it_may_not_make(factory, caplog):
    """It propagates: it is not a failed creation, after which the cycle
    would go on to warming (here with nothing to warm, so it would return)."""
    await commit(factory, config(desired_pool_size=2))
    svc = flow_service()

    with pytest.raises(NotLeader):
        await replenisher.run_once(svc, factory, is_leader=no)

    assert fly_calls(svc) == []
    assert errors(caplog) == []


async def test_the_replenisher_cycle_stops_at_a_warm_up_it_may_not_make(factory, caplog):
    await commit(factory, config(warm_pool_min=1), machine("m1", "cold"))
    svc = flow_service()

    with pytest.raises(NotLeader):
        await replenisher.run_once(svc, factory, is_leader=no)

    assert (await row(factory, "m1")).pool == "cold"
    assert fly_calls(svc) == []
    assert errors(caplog) == []


# --- The TTL enforcer ---


async def test_the_ttl_enforcer_begins_no_release_when_not_leader(factory):
    await commit(
        factory,
        machine("m1", "assigned", session_id="s1"),
        expired_session(),
    )
    svc = flow_service()
    pm = PoolManager(svc, MagicMock(), ProxyService(svc), session_factory=factory)

    assert await ttl_enforcer.run_once(pm, factory, is_leader=no) == []

    assert (await session_row(factory, "s1")).status == "live"
    assert (await row(factory, "m1")).pool == "assigned"
    assert fly_calls(svc) == []


# --- The destroy processor ---


async def test_the_destroy_processor_pops_nothing_when_not_leader(factory):
    await commit(factory, machine("m1", "destroy_queue"))
    before = await row(factory, "m1")
    svc = flow_service()

    with pytest.raises(NotLeader):
        await destroy_processor.process_one(svc, factory, is_leader=no)

    assert await row(factory, "m1") == before
    assert fly_calls(svc) == []


async def test_a_delete_not_sent_leaves_the_machine_destroying(factory, caplog):
    await commit(factory, machine("m1", "destroy_queue"))
    svc = flow_service()

    result = await destroy_processor.process_one(svc, factory, is_leader=answers(True, False))

    assert result == "m1"
    assert (await row(factory, "m1")).pool == "destroying"
    assert fly_calls(svc) == []
    assert errors(caplog) == []


# --- The dead watcher ---


async def one_snapshot(factory):
    snapshots, now = await dead_watcher.take_snapshot(factory)
    return snapshots[0], now


async def test_the_dead_watcher_does_not_list_when_not_leader(factory):
    await commit(factory, machine("m1", "hot"))
    svc = fly_service([])

    with pytest.raises(NotLeader):
        await dead_watcher.run_once(svc, factory, is_leader=no)

    assert fly_calls(svc) == []
    assert (await row(factory, "m1")).pool == "hot"


@pytest.mark.parametrize("pool, listed", [("hot", "stopped"), ("cold", "started")])
async def test_a_repair_is_not_written_when_not_leader(factory, pool, listed):
    await commit(factory, machine("m1", pool))
    before = await row(factory, "m1")
    snapshot, now = await one_snapshot(factory)
    repair = dead_watcher.decide(snapshot, fly("m1", listed), now)
    svc = fly_service()

    with pytest.raises(NotLeader):
        await dead_watcher.apply_repair(factory, svc, snapshot, repair, is_leader=no)

    assert await row(factory, "m1") == before
    assert await events(factory) == []
    assert fly_calls(svc) == []


async def test_a_stop_repair_not_sent_leaves_the_machine_stopping(factory, caplog):
    await commit(factory, machine("m1", "cold"))
    snapshot, now = await one_snapshot(factory)
    repair = dead_watcher.decide(snapshot, fly("m1", "started"), now)
    svc = fly_service()

    applied = await dead_watcher.apply_repair(
        factory, svc, snapshot, repair, is_leader=answers(True, False)
    )

    assert applied is True
    assert (await row(factory, "m1")).pool == "stopping"
    assert fly_calls(svc) == []
    assert errors(caplog) == []


async def test_reconcile_raises_not_leader_instead_of_reading(factory, caplog):
    """Not taken for a read that failed."""
    await commit(factory, machine("m1", "hot"))
    snapshot, now = await one_snapshot(factory)
    svc = fly_service([fly("m1", "stopped")])

    with pytest.raises(NotLeader):
        await dead_watcher.reconcile(
            factory, svc, snapshot, fly("m1", "stopped"), now, is_leader=no
        )

    assert fly_calls(svc) == []
    assert "Could not read" not in caplog.text


@pytest.mark.parametrize(
    "given", [(False,), (True, False), (True, True, False)],
    ids=["before-pre-read", "before-read", "before-write"],
)
async def test_an_orphan_is_not_adopted_when_not_leader(factory, given, caplog):
    orphan = fly("m_orphan", "started", name="browser-orphan")
    svc = fly_service([orphan])

    with pytest.raises(NotLeader):
        await dead_watcher.adopt_if_confirmed(
            factory, svc, orphan, set(), datetime.now(timezone.utc),
            is_leader=answers(*given),
        )

    assert svc.find_machine.await_count == (1 if len(given) == 3 else 0)
    assert await events(factory) == []
    assert "Could not read" not in caplog.text


# --- The loops ---

LOOPS = {
    "replenisher": (replenisher, "run_once"),
    "ttl_enforcer": (ttl_enforcer, "run_once"),
    "destroy_processor": (destroy_processor, "process_one"),
    "dead_watcher": (dead_watcher, "run_once"),
}


def loop_of(name: str, svc, factory, leadership):
    if name == "ttl_enforcer":
        return ttl_enforcer.ttl_enforcer_loop(
            svc, MagicMock(), ProxyService(svc), factory, leadership=leadership
        )
    if name == "replenisher":
        return replenisher.replenisher_loop(svc, factory, leadership=leadership)
    if name == "destroy_processor":
        return destroy_processor.destroy_processor_loop(svc, factory, leadership=leadership)
    return dead_watcher.dead_watcher_loop(svc, factory, leadership=leadership)


async def work_for_every_worker(factory) -> None:
    await commit(
        factory,
        config(desired_pool_size=10, warm_pool_min=2),
        machine("m_cold", "cold"),
        machine("m_assigned", "assigned", session_id="s1"),
        expired_session("s1", "m_assigned"),
        # Live but bound to no machine: the watcher's sweep would end it,
        # a write made before any Fly call.
        expired_session("s_unbound", "m_cold"),
        machine("m_queued", "destroy_queue"),
    )


@pytest.mark.parametrize("name", LOOPS)
async def test_a_loop_that_does_not_lead_touches_neither_database_nor_fly(
    factory, monkeypatch, name
):
    await work_for_every_worker(factory)
    module, step = LOOPS[name]
    real_step = getattr(module, step)
    steps = []

    async def counted(*args, **kwargs):
        steps.append(1)
        return await real_step(*args, **kwargs)

    monkeypatch.setattr(module, step, counted)
    opened = MagicMock(side_effect=factory)
    svc = flow_service()
    switch = Switch(leading=False)

    await run_cycles(
        monkeypatch, module, loop_of(name, svc, opened, switch), cycles=3
    )

    assert switch.asked == 3  # once at the top of every cycle
    assert steps == []
    opened.assert_not_called()
    assert fly_calls(svc) == []


@pytest.mark.parametrize("name", LOOPS)
async def test_a_loop_starts_working_on_the_cycle_after_it_leads(
    factory, monkeypatch, name
):
    module, step = LOOPS[name]
    switch = Switch(leading=False)
    seen = []

    async def record(*args, **kwargs):
        seen.append(kwargs["is_leader"])

    monkeypatch.setattr(module, step, record)

    def lead():
        assert seen == []
        switch.leading = True

    await run_cycles(
        monkeypatch, module, loop_of(name, flow_service(), factory, switch),
        cycles=2, on_sleep=lead,
    )

    # The cycle is handed the loop's check, to ask before every Fly call.
    assert seen == [switch]


@pytest.mark.parametrize("name", LOOPS)
async def test_a_cycle_stopped_part_way_is_not_logged_as_an_error(
    factory, monkeypatch, name, caplog
):
    module, step = LOOPS[name]
    monkeypatch.setattr(module, step, AsyncMock(side_effect=NotLeader()))

    await run_cycles(
        monkeypatch, module, loop_of(name, flow_service(), factory, Switch()), cycles=2
    )

    assert getattr(module, step).await_count == 2
    assert errors(caplog) == []


@pytest.mark.parametrize("name", LOOPS)
def test_a_loop_cannot_be_started_without_a_leadership_check(name):
    module, _ = LOOPS[name]
    loop = getattr(module, f"{name}_loop")
    args = (None, None, None) if name == "ttl_enforcer" else (None,)

    with pytest.raises(TypeError, match="leadership"):
        loop(*args)
