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

from sqlalchemy import select, update

from app.db.models import Machine, Session
from app.services.pool_manager import PoolManager
from app.services.proxy_service import ProxyService
from app.workers import dead_watcher, replenisher
from tests.pg.helpers import make_machine
from tests.worker_support import ago, boot_browser, fly, flow_service


class BootingFly:
    """``flow_service`` with a browser that boots over ``probes`` probes,
    a Fly list and read that report the steel_health check critical until
    the browser answers, and a record of the pooled connections checked out
    at each probe. ``during_boot`` runs at each failing probe."""

    def __init__(self, engine, probes: int) -> None:
        self.engine = engine
        self.svc = boot_browser(flow_service(), probes)
        self.checked_out: list[int] = []
        self.during_boot = None
        self.answered = False
        answer = self.svc.browser_healthy.side_effect

        async def probe(machine_id, ip):
            self.checked_out.append(engine.pool.checkedout())
            healthy = await answer(machine_id, ip)
            if healthy:
                self.answered = True
            elif self.during_boot is not None:
                await self.during_boot(machine_id)
            return healthy

        self.svc.browser_healthy.side_effect = probe

        def entry(machine_id):
            # Critical until the browser answers, then for this test still
            # critical: the check lags (Fly evaluates it every 10s).
            return fly(machine_id, "started", critical=True, private_ip="fdaa::1")

        self.svc.list_machines = AsyncMock(side_effect=lambda: [entry("m1")])
        self.svc.find_machine = AsyncMock(side_effect=entry)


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

    assert watcher_saw == ["starting"] * 3
    assert booting.answered
    assert await _pool(pg_sessions, "m1") == "assigned"
    # The pass right after the assignment, Fly's check still critical (it
    # lags the browser): the session survives.
    await dead_watcher.run_once(booting.svc, pg_sessions)
    assert await _pool(pg_sessions, "m1") == "assigned"
    assert await _session(pg_sessions, view["id"]) == ("live", None)
    # Nothing was checked out while the flow waited for the browser.
    assert set(booting.checked_out) == {0}

    # Past the boot grace, the same critical check ends it.
    async with pg_sessions() as db:
        await db.execute(
            update(Machine)
            .where(Machine.id == "m1")
            .values(state_changed_at=ago(dead_watcher.BOOT_GRACE_SECONDS + 1))
        )
        await db.commit()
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

    assert watcher_saw == ["starting"] * 2
    await dead_watcher.run_once(booting.svc, pg_sessions)
    assert await _pool(pg_sessions, "m1") == "hot"
    assert set(booting.checked_out) == {0}
