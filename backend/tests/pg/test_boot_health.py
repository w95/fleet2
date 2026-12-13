"""The browser's boot against real Postgres: the health gate on starts, and
the dead watcher's boot grace.

Seen on the first deploy to real Fly: a machine reads ``started`` about a
second after a start, its browser answers 25 to 30 seconds later, and Fly's
``steel_health`` check reads ``critical`` in between. A session created
through a cold start was ended in the second it was assigned:

    00:21:36 84e2e39a4d6d58 cold -> starting (session_cold_start)
    00:21:37 84e2e39a4d6d58 starting -> assigned (session_claim)
    00:21:37 84e2e39a4d6d58 assigned -> destroy_queue (health_check_failed)

Here the fake browser boots over a number of probes, and the fake Fly
reports the check critical until it has, and the dead watcher runs while the
machine boots and again once it is assigned.
"""

from unittest.mock import AsyncMock, MagicMock

from sqlalchemy import select

from app.db.models import Machine, Session
from app.services.pool_manager import PoolManager
from app.services.proxy_service import ProxyService
from app.workers import dead_watcher, replenisher
from tests.pg.helpers import make_machine
from app.workers.phases import check_status
from tests.worker_support import boot_browser, fly, flow_service


class BootingFly:
    """``flow_service`` with a browser that boots over ``probes`` reads
    (``boot_browser``: Fly's check critical until then, with the start
    event), the Fly list answering what a read answers, and a record of the
    pooled connections checked out at each read of a started machine.
    ``during_boot`` runs at each read that sees the check critical."""

    def __init__(self, engine, probes: int) -> None:
        self.engine = engine
        self.svc = boot_browser(flow_service(), probes)
        self.checked_out: list[int] = []
        self.during_boot = None
        self.override = None  # a fixed answer for every read, once set
        self.answered = False
        self._watching = False
        answer = self.svc.find_machine.side_effect

        async def find(machine_id):
            if self.override is not None:
                return self.override
            found = await answer(machine_id)
            if self._watching:
                return found
            status = check_status(found, "chrome_cdp")
            if status in ("critical", "passing") and found.get("events"):
                self.checked_out.append(engine.pool.checkedout())
            if status == "passing":
                self.answered = True
            elif status == "critical" and self.during_boot is not None:
                self._watching = True
                try:
                    await self.during_boot(machine_id)
                finally:
                    self._watching = False
            return found

        self.svc.find_machine = AsyncMock(side_effect=find)

        async def listed():
            return [await self.svc.find_machine("m1")]

        self.svc.list_machines = AsyncMock(side_effect=listed)


async def _pool(pg_sessions, machine_id):
    async with pg_sessions() as db:
        return (await db.execute(select(Machine.pool).where(Machine.id == machine_id))).scalar_one()


async def _session(pg_sessions, session_id):
    async with pg_sessions() as db:
        found = (await db.execute(select(Session).where(Session.id == session_id))).scalar_one()
        return found.status, found.release_reason


async def test_a_cold_start_session_survives_its_machines_booting_check(
    pg_engine, pg_sessions, pg_seed
):
    await pg_seed(make_machine("m1", pool="cold"))
    booting = BootingFly(pg_engine, probes=3)
    watcher_saw = []

    async def watch(machine_id):
        # A dead watcher pass while the browser boots and Fly reads the
        # check critical: the machine is starting, inside its deadline.
        await dead_watcher.run_once(booting.svc, pg_sessions)
        watcher_saw.append(await _pool(pg_sessions, machine_id))

    booting.during_boot = watch
    pm = PoolManager(booting.svc, MagicMock(), ProxyService(booting.svc), session_factory=pg_sessions)

    view = await pm.create_session(ttl=600, api_key="k")

    # (The watcher's own reads count towards the fake's boot too.)
    assert watcher_saw and set(watcher_saw) == {"starting"}
    assert booting.answered
    assert await _pool(pg_sessions, "m1") == "assigned"
    # Nothing was checked out while the flow waited for the check.
    assert set(booting.checked_out) == {0}
    # The pass right after the assignment, Fly's check critical again (it
    # lags, or turned): Fly started the machine two seconds ago, so the
    # session survives.
    booting.override = fly("m1", "started", critical=True, started_ago=2)
    await dead_watcher.run_once(booting.svc, pg_sessions)
    assert await _pool(pg_sessions, "m1") == "assigned"
    assert await _session(pg_sessions, view["id"]) == ("live", None)

    # Fly's last start past the boot grace, the check still critical: ended.
    booting.override = fly(
        "m1", "started", critical=True, started_ago=dead_watcher.BOOT_GRACE_SECONDS + 1
    )
    await dead_watcher.run_once(booting.svc, pg_sessions)
    assert await _pool(pg_sessions, "m1") == "destroy_queue"
    assert await _session(pg_sessions, view["id"]) == ("lost", "health_check_failed")


async def test_a_warmed_machine_survives_its_booting_check(pg_engine, pg_sessions, pg_seed):
    """The other half of the deploy's evidence: hot, then destroy_queue five
    seconds later."""
    await pg_seed(make_machine("m1", pool="cold"))
    booting = BootingFly(pg_engine, probes=2)
    watcher_saw = []

    async def watch(machine_id):
        await dead_watcher.run_once(booting.svc, pg_sessions)
        watcher_saw.append(await _pool(pg_sessions, machine_id))

    booting.during_boot = watch

    assert await replenisher.warm_up(pg_sessions, booting.svc) == replenisher.WARMED

    assert watcher_saw and set(watcher_saw) == {"starting"}
    assert set(booting.checked_out) == {0}
    booting.override = fly("m1", "started", critical=True, started_ago=5)
    await dead_watcher.run_once(booting.svc, pg_sessions)
    assert await _pool(pg_sessions, "m1") == "hot"


async def test_warm_ups_run_together(pg_engine, pg_sessions, pg_seed, monkeypatch):
    """Three cold machines, a warm minimum of three: the replenisher sends
    the three starts, then the three wait for their checks at once. (A
    read may see connections checked out by its siblings' claims and
    commits, so the count is not asserted here; that no flow holds one
    during its own reads is the single-flow tests above.)"""
    from app.db.models import PoolConfig

    monkeypatch.setattr(replenisher, "RATE_LIMIT_SECONDS", 0)
    async with pg_sessions() as db:
        config = await db.get(PoolConfig, 1)
        config.desired_pool_size, config.warm_pool_min, config.max_burst_size = 3, 3, 5
        await db.commit()
    await pg_seed(*(make_machine(f"c{i}", pool="cold") for i in range(3)))
    svc = boot_browser(flow_service(), 3)
    answer = svc.find_machine.side_effect
    waiting: set[str] = set()
    most = 0

    async def find(machine_id):
        nonlocal most
        found = await answer(machine_id)
        if check_status(found, "chrome_cdp") == "critical":
            waiting.add(machine_id)
        else:
            waiting.discard(machine_id)
        most = max(most, len(waiting))
        return found

    svc.find_machine = AsyncMock(side_effect=find)

    await replenisher.run_once(svc, pg_sessions)

    assert {await _pool(pg_sessions, f"c{i}") for i in range(3)} == {"hot"}
    assert most == 3


async def test_steel_health_passing_alone_does_not_assign_a_machine(
    pg_engine, pg_sessions, pg_seed, monkeypatch
):
    """Steel answers /v1/health before Chromium is up: with chrome_cdp still
    critical the cold start fails its health wait and nothing is assigned."""
    from app.services.pool_manager import NoMachines
    from app.workers import phases

    monkeypatch.setattr(phases, "BROWSER_HEALTH_SECONDS", 0.3)
    await pg_seed(make_machine("m1", pool="cold"))
    svc = boot_browser(flow_service(), None)  # steel passes, chrome_cdp never
    pm = PoolManager(svc, MagicMock(), ProxyService(svc), session_factory=pg_sessions)

    import pytest

    with pytest.raises(NoMachines):
        await pm.create_session(ttl=600, api_key="k")

    assert await _pool(pg_sessions, "m1") == "starting"
    statuses = {(check_status(r, "steel_health"), check_status(r, "chrome_cdp"))
                for r in [await svc.find_machine("m1")]}
    assert statuses == {("passing", "critical")}


async def test_a_dead_hot_machine_is_queued_for_destroy_by_the_hot_claim(pg_sessions, pg_seed):
    """The read in hand proves it critical past the grace: starting ->
    destroy_queue (health_check_failed), guarded on the claim, and the next
    hot machine is handed out."""
    from app.db.models import MachineStateTransition

    await pg_seed(make_machine("h1", pool="hot"), make_machine("h2", pool="hot"))
    svc = flow_service()
    reads = []

    async def find(machine_id):
        reads.append(machine_id)
        return fly(machine_id, "started", critical=(len(reads) == 1), started_ago=600)

    svc.find_machine = AsyncMock(side_effect=find)
    pm = PoolManager(svc, MagicMock(), ProxyService(svc), session_factory=pg_sessions)

    view = await pm.create_session(ttl=600, api_key="k")

    dead = reads[0]
    assert view["machine_id"] != dead
    assert await _pool(pg_sessions, dead) == "destroy_queue"
    async with pg_sessions() as db:
        last = (await db.execute(
            select(MachineStateTransition.from_state, MachineStateTransition.to_state,
                   MachineStateTransition.reason)
            .where(MachineStateTransition.machine_id == dead)
            .order_by(MachineStateTransition.id.desc()).limit(1)
        )).one()
    assert tuple(last) == ("starting", "destroy_queue", "health_check_failed")
