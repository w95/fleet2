"""The replenisher's three-phase creation and warm-up, and its sizing."""

import asyncio
import logging
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio

from app.config import settings
from app.db import states
from app.db.models import PoolConfig
from app.workers import replenisher
from app.workers.phases import FlyCallFailed
from tests.worker_support import (
    commit,
    events,
    file_engine,
    flow_service,
    machine,
    row,
    sessions_for,
    transitions,
)


@pytest_asyncio.fixture
async def factory(tmp_path):
    engine = await file_engine(tmp_path / "replenisher.db")
    yield sessions_for(engine)
    await engine.dispose()


@pytest.fixture(autouse=True)
def no_rate_limit_sleep(monkeypatch):
    """The 1s pause between machines is skipped; polls still yield."""
    real_sleep = asyncio.sleep

    async def sleep(seconds, *args):
        await real_sleep(0)

    monkeypatch.setattr(replenisher.asyncio, "sleep", sleep)


def config(**fields) -> PoolConfig:
    values = dict(
        id=1, desired_pool_size=3, warm_pool_min=0, max_burst_size=5,
        default_region="iad", machine_size="shared-cpu-2x", machine_memory_mb=2048,
        browser_image="test:latest", paused=False,
    )
    values.update(fields)
    return PoolConfig(**values)


def numbered_creates(svc, prefix="m_new"):
    """create_machine answers a new ID each time."""
    counter = iter(range(1, 100))

    async def create(**kwargs):
        return {"id": f"{prefix}_{next(counter)}", "private_ip": "fdaa::9"}

    svc.create_machine = AsyncMock(side_effect=create)


# --- Sizing ---


async def test_provisioning_counts_toward_the_total(factory):
    """Machines still being set up are not created twice."""
    await commit(
        factory,
        config(desired_pool_size=3),
        machine("p1", "provisioning"),
        machine("p2", "provisioning"),
        machine("c1", "cold"),
    )
    svc = flow_service()

    await replenisher.run_once(svc, factory)

    svc.create_machine.assert_not_called()


async def test_destroying_machines_do_not_count_but_the_queue_does(factory):
    await commit(
        factory,
        config(desired_pool_size=4),
        machine("h1", "hot"),
        machine("g1", "destroying"),
        machine("q1", "destroy_queue"),
    )
    svc = flow_service()
    numbered_creates(svc)

    await replenisher.run_once(svc, factory)

    # total = hot + destroy_queue = 2 of 4
    assert svc.create_machine.await_count == 2


async def test_starting_counts_as_warm(factory):
    """A machine already being started is not started again."""
    await commit(
        factory,
        config(desired_pool_size=4, warm_pool_min=2),
        machine("s1", "starting"),
        machine("h1", "hot"),
        machine("c1", "cold"),
        machine("c2", "cold"),
    )
    svc = flow_service()

    await replenisher.run_once(svc, factory)

    svc.start_machine.assert_not_called()


async def test_one_starting_and_a_warm_minimum_of_two_warms_exactly_one(factory):
    await commit(
        factory,
        config(desired_pool_size=4, warm_pool_min=2),
        machine("s1", "starting"),
        machine("c1", "cold"),
        machine("c2", "cold"),
        machine("c3", "cold"),
    )
    svc = flow_service()

    await replenisher.run_once(svc, factory)

    assert svc.start_machine.await_count == 1


async def test_provisioning_and_stopping_machines_are_never_warmed(factory):
    await commit(
        factory,
        config(desired_pool_size=2, warm_pool_min=2),
        machine("p1", "provisioning"),
        machine("t1", "stopping"),
    )
    svc = flow_service()

    await replenisher.run_once(svc, factory)

    svc.start_machine.assert_not_called()


# --- Creation ---


async def test_creation_registers_provisioning_and_ends_cold(factory):
    await commit(factory, config())
    svc = flow_service()
    seen = []

    async def stop(machine_id):
        seen.append((await row(factory, machine_id)).pool)

    svc.stop_machine.side_effect = stop

    outcome = await replenisher.create_machine(factory, svc, "iad", "img:1")

    assert outcome == replenisher.CREATED
    # Registered (committed) before the Fly stop, and unclaimable meanwhile.
    assert seen == [states.PROVISIONING]
    assert (await row(factory, "m_new")).pool == states.COLD
    assert await transitions(factory, "m_new") == [
        ("created", "provisioning", "replenisher"),
        ("provisioning", "cold", "provisioned"),
    ]
    assert [e[0] for e in await events(factory)] == ["machine_created"]


async def test_creation_paused_after_the_fly_create_registers_destroy_queue_and_sets_nothing_up(
    factory,
):
    """Pool stop commits after the pause check and before registration: the
    create already sent is the accepted overlap, and the machine is queued
    for destroy, not provisioned."""
    from app.db.operations import upsert_pool_config

    await commit(factory, config())
    svc = flow_service()

    async def create_then_pause(**kwargs):
        async with factory() as db:
            await upsert_pool_config(db, paused=True)
            await db.commit()
        return {"id": "m_new", "private_ip": "fdaa::9"}

    svc.create_machine.side_effect = create_then_pause

    outcome = await replenisher.create_machine(factory, svc, "iad", "img:1")

    assert outcome == replenisher.PAUSED
    assert (await row(factory, "m_new")).pool == states.DESTROY_QUEUE
    svc.stop_machine.assert_not_called()
    svc.update_machine.assert_not_called()


async def test_creation_sends_the_domain_update_with_skip_launch(factory, monkeypatch):
    monkeypatch.setattr(settings, "browser_proxy_domain", "proxy.test")
    await commit(factory, config())
    svc = flow_service()
    svc.create_machine.return_value = {
        "id": "m_new", "private_ip": "fdaa::9", "config": {"env": {"A": "1"}},
    }

    await replenisher.create_machine(factory, svc, "iad", "img:1")

    svc.update_machine.assert_awaited_once()
    args, kwargs = svc.update_machine.await_args
    assert args[0] == "m_new"
    assert args[1]["env"] == {"A": "1", "DOMAIN": "m_new.proxy.test"}
    assert kwargs == {"skip_launch": True}


async def test_creation_without_a_proxy_domain_sends_no_update(factory, monkeypatch):
    monkeypatch.setattr(settings, "browser_proxy_domain", "")
    await commit(factory, config())
    svc = flow_service()

    await replenisher.create_machine(factory, svc, "iad", "img:1")

    svc.update_machine.assert_not_called()
    assert (await row(factory, "m_new")).pool == states.COLD


async def test_creation_stays_provisioning_when_the_final_read_is_not_stopped(
    factory, monkeypatch, caplog
):
    """Cold means confirmed stopped after the last mutation: a machine Fly
    reports started after its update is not marked cold, and the warning
    names what Fly said."""
    monkeypatch.setattr(settings, "browser_proxy_domain", "proxy.test")
    monkeypatch.setattr(replenisher, "CONFIRM_STOPPED_SECONDS", 0.3)
    await commit(factory, config())
    svc = flow_service()
    reads = []

    async def find(machine_id):
        reads.append(1)
        # The first read (after the stop) says stopped; the update then
        # started the machine again.
        return {"id": machine_id, "state": "stopped" if len(reads) == 1 else "started"}

    svc.find_machine.side_effect = find

    with caplog.at_level(logging.WARNING, logger="app.workers.replenisher"):
        outcome = await replenisher.create_machine(factory, svc, "iad", "img:1")

    assert outcome == replenisher.INCOMPLETE
    assert (await row(factory, "m_new")).pool == states.PROVISIONING
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any("m_new" in w and "started" in w for w in warnings), warnings


@pytest.mark.parametrize("failing", ["stop_machine", "update_machine"])
async def test_a_failed_mutation_leaves_the_machine_provisioning(
    factory, monkeypatch, failing
):
    monkeypatch.setattr(settings, "browser_proxy_domain", "proxy.test")
    await commit(factory, config())
    svc = flow_service()
    getattr(svc, failing).side_effect = RuntimeError("Fly refused")

    outcome = await replenisher.create_machine(factory, svc, "iad", "img:1")

    assert outcome == replenisher.INCOMPLETE
    assert (await row(factory, "m_new")).pool == states.PROVISIONING


async def test_a_creation_that_lost_to_adoption_provisions_nothing(factory):
    await commit(factory, config(), machine("m_new", "destroy_queue", generation=3))
    before = await row(factory, "m_new")
    svc = flow_service()

    outcome = await replenisher.create_machine(factory, svc, "iad", "img:1")

    assert outcome == replenisher.ADOPTED
    assert await row(factory, "m_new") == before
    for call in ("stop_machine", "update_machine", "destroy_machine", "wait_for_state"):
        getattr(svc, call).assert_not_called()


# --- Cycle ---


async def test_a_failed_set_up_stops_creating_for_the_cycle(factory):
    """A set-up that fails is likely to fail again: one machine is created,
    not max_burst of them."""
    await commit(factory, config(desired_pool_size=5, max_burst_size=5))
    svc = flow_service()
    numbered_creates(svc)
    svc.stop_machine.side_effect = RuntimeError("Fly refused")

    await replenisher.run_once(svc, factory)

    assert svc.create_machine.await_count == 1


async def test_an_adopted_creation_does_not_stop_the_cycle(factory):
    await commit(
        factory,
        config(desired_pool_size=5, max_burst_size=3),
        machine("m_taken", "destroy_queue"),
    )
    svc = flow_service()
    svc.create_machine.return_value = {"id": "m_taken", "private_ip": "fdaa::9"}

    await replenisher.run_once(svc, factory)

    assert svc.create_machine.await_count == 3


async def test_a_paused_creation_ends_the_cycle(factory):
    """Pause arrives between the Fly create and its registration."""
    await commit(factory, config(desired_pool_size=5))
    svc = flow_service()

    async def create_then_pause(**kwargs):
        from app.db.operations import upsert_pool_config

        async with factory() as db:
            await upsert_pool_config(db, paused=True)
            await db.commit()
        return {"id": "m_new", "private_ip": "fdaa::9"}

    svc.create_machine.side_effect = create_then_pause

    await replenisher.run_once(svc, factory)

    assert svc.create_machine.await_count == 1
    assert (await row(factory, "m_new")).pool == states.DESTROY_QUEUE


# --- Warm-up ---


async def test_warm_up_commits_starting_before_the_start_and_ends_hot(factory):
    await commit(factory, config(), machine("c1", "cold"))
    svc = flow_service()
    seen = []

    async def start(machine_id):
        seen.append((await row(factory, machine_id)).pool)

    svc.start_machine.side_effect = start

    outcome = await replenisher.warm_up(factory, svc)

    assert outcome == replenisher.WARMED
    assert seen == [states.STARTING]
    assert (await row(factory, "c1")).pool == states.HOT
    assert await transitions(factory, "c1") == [
        ("cold", "starting", "replenisher_warm"),
        ("starting", "hot", "replenisher_warm"),
    ]


async def test_a_failed_warm_up_leaves_the_machine_starting(factory):
    await commit(factory, config(), machine("c1", "cold"))
    svc = flow_service()
    svc.start_machine.side_effect = RuntimeError("Fly refused")

    with pytest.raises(FlyCallFailed):
        await replenisher.warm_up(factory, svc)

    assert (await row(factory, "c1")).pool == states.STARTING


async def test_warm_up_claims_nothing_while_paused(factory):
    await commit(factory, config(paused=True), machine("c1", "cold"))
    svc = flow_service()

    assert await replenisher.warm_up(factory, svc) == replenisher.PAUSED

    assert (await row(factory, "c1")).pool == states.COLD
    svc.start_machine.assert_not_called()


async def test_a_pause_during_a_warm_up_queues_the_machine_instead_of_making_it_hot(
    factory,
):
    """Pool stop commits while the start is in flight: phase 3 sees the pause
    (or the takeover) and the machine does not become hot."""
    from app.db.operations import transition_machine, upsert_pool_config

    await commit(factory, config(), machine("c1", "cold"))
    svc = flow_service()

    async def start_and_pause(machine_id):
        async with factory() as db:
            await upsert_pool_config(db, paused=True)
            await transition_machine(
                db, machine_id, states.DESTROY_QUEUE, {states.STARTING}, reason="pool_stop"
            )
            await db.commit()

    svc.start_machine.side_effect = start_and_pause

    outcome = await replenisher.warm_up(factory, svc)

    assert outcome == replenisher.PAUSED
    assert (await row(factory, "c1")).pool == states.DESTROY_QUEUE


# --- Counts are read again before each warm claim ---


async def test_warm_up_recounts_before_each_claim(factory, monkeypatch):
    """Three warm-ups are needed at the start of the cycle. Two machines
    become hot just after the first one is claimed (a session was released,
    another worker warmed them); the stale count would still start three."""
    await commit(
        factory,
        config(desired_pool_size=6, warm_pool_min=3),
        *(machine(f"c{i}", "cold") for i in range(4)),
    )
    svc = flow_service()
    real_claim = replenisher._claim_warm
    claims = []

    async def claim_then_change(*args, **kwargs):
        claim = await real_claim(*args, **kwargs)
        claims.append(claim)
        if len(claims) == 1:
            await commit(factory, machine("h1", "hot"), machine("h2", "hot"))
        return claim

    monkeypatch.setattr(replenisher, "_claim_warm", claim_then_change)

    await replenisher.run_once(svc, factory)

    assert svc.start_machine.await_count == 1


async def test_warm_up_with_no_change_in_the_counts_starts_as_many_as_needed(factory):
    """The control: with nothing changing mid-cycle all three are started."""
    await commit(
        factory,
        config(desired_pool_size=6, warm_pool_min=3),
        *(machine(f"c{i}", "cold") for i in range(4)),
    )
    svc = flow_service()

    await replenisher.run_once(svc, factory)

    assert svc.start_machine.await_count == 3
