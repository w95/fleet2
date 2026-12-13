"""A session's hot claim probes the machine's browser before handing it out,
against real Postgres: a machine whose Chromium has died (Steel's API up,
``steel_health`` passing, the probe not ready on two looks) is queued for
destroy, guarded, and never assigned; nothing is held open during the
probe; concurrent allocations never share a machine."""

import asyncio

import pytest
from unittest.mock import MagicMock
from sqlalchemy import select

from app.db.models import Machine, MachineStateTransition, Session
from app.services import pool_manager
from app.services.pool_manager import PoolManager
from app.services.proxy_service import ProxyService
from tests.pg.helpers import make_machine
from tests.worker_support import flow_service


@pytest.fixture(autouse=True)
def no_pause(monkeypatch):
    monkeypatch.setattr(pool_manager, "HOT_RECHECK_PAUSE_SECONDS", 0)


def _pm(svc, pg_sessions):
    return PoolManager(svc, MagicMock(), ProxyService(svc), session_factory=pg_sessions)


async def _pools(pg_sessions) -> dict:
    async with pg_sessions() as db:
        return dict((await db.execute(select(Machine.id, Machine.pool))).all())


async def test_a_dead_hot_machine_is_queued_and_the_next_serves(pg_engine, pg_sessions, pg_seed):
    await pg_seed(make_machine("h1", pool="hot"), make_machine("h2", pool="hot"))
    svc = flow_service()
    checked_out = []
    order = []
    answer = svc.browser_ready.side_effect

    async def probe(machine_id):
        checked_out.append(pg_engine.pool.checkedout())
        if not order:
            order.append(machine_id)
            svc.browser_override[machine_id] = "dead"
        return await answer(machine_id)

    svc.browser_ready.side_effect = probe

    view = await _pm(svc, pg_sessions).create_session(ttl=600, api_key="k")

    dead = order[0]
    assert view["machine_id"] != dead
    assert set(checked_out) == {0}
    pools = await _pools(pg_sessions)
    assert pools[dead] == "destroy_queue"
    async with pg_sessions() as db:
        last = (await db.execute(
            select(MachineStateTransition.from_state, MachineStateTransition.to_state,
                   MachineStateTransition.reason)
            .where(MachineStateTransition.machine_id == dead)
            .order_by(MachineStateTransition.id.desc()).limit(1)
        )).one()
        sessions_on_dead = (await db.execute(
            select(Session.id).where(Session.machine_id == dead)
        )).all()
    assert tuple(last) == ("starting", "destroy_queue", "hot_not_ready")
    assert sessions_on_dead == []


async def test_concurrent_allocations_never_share_a_machine(pg_sessions, pg_seed):
    """Four requests at once, four hot machines (one dead) and one cold: the
    dead one is claimed by somebody, queued for destroy, and every request
    ends on a machine of its own."""
    await pg_seed(
        *(make_machine(f"h{i}", pool="hot") for i in range(4)),
        make_machine("c1", pool="cold"),
    )
    svc = flow_service()
    svc.browser_override["h0"] = "dead"
    pm = _pm(svc, pg_sessions)

    views = await asyncio.gather(*(pm.create_session(ttl=600, api_key="k") for _ in range(4)))

    machines = [v["machine_id"] for v in views]
    assert len(set(machines)) == 4
    assert "h0" not in machines
    pools = await _pools(pg_sessions)
    assert pools["h0"] == "destroy_queue"
    assert sorted(p for m, p in pools.items() if m != "h0") == ["assigned"] * 4
