"""A session's hot claim checks its machine with Fly (F2), against real
Postgres: each Fly answer, the outcome guarded on the claim, no connection
held during the read, one read per hot allocation, and concurrent
allocations never assigning one machine."""

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy import select

from app.db import operations as ops
from app.db import states
from app.db.models import Machine, MachineStateTransition, Session
from app.services import pool_manager
from app.services.pool_manager import NoMachines, PoolManager
from app.services.proxy_service import ProxyService
from tests.pg.helpers import make_machine, run_together
from tests.worker_support import fly as fly_entry


class Fly:
    """A mocked MachineService recording ``(name, machine, checked_out)``
    for every call. ``answers[machine]`` is what a read by ID of that
    machine reports: a state, None (404), an exception, or ``"hang"``;
    ``started`` by default, and ``stopped`` once a stop was sent."""

    def __init__(self, engine):
        self.engine = engine
        self.calls: list[tuple] = []
        self.answers: dict = {}
        self.during_read = None
        self.svc = MagicMock()
        for name in (
            "start_machine", "stop_machine", "cordon", "uncordon", "set_metadata",
        ):
            setattr(self.svc, name, AsyncMock(side_effect=self._record(name)))
        self.svc.wait_for_state = AsyncMock(side_effect=self._record("wait_for_state", True))
        self.svc.find_machine = AsyncMock(side_effect=self._find)
        self.svc.browser_ready = AsyncMock(side_effect=self._record("browser_ready", True))

    def _record(self, name, result=None):
        async def call(machine_id, *args, **kwargs):
            self.calls.append((name, machine_id, self.engine.pool.checkedout()))
            return result

        return call

    async def _find(self, machine_id):
        self.calls.append(("find_machine", machine_id, self.engine.pool.checkedout()))
        if self.during_read is not None:
            await self.during_read(machine_id)
        if any(c[:2] == ("stop_machine", machine_id) for c in self.calls):
            return {"id": machine_id, "state": "stopped"}
        answer = self.answers.get(machine_id, "started")
        if answer == "hang":
            await asyncio.Event().wait()
        if isinstance(answer, Exception):
            raise answer
        if answer == "started":
            # Running, its browser healthy as Fly's check says.
            return fly_entry(machine_id, "started", started_ago=1)
        return None if answer is None else {"id": machine_id, "state": answer}

    def reads(self) -> list[str]:
        """The hot claims' reads: a read of a machine after a start was sent
        to it is a cold start's wait for its health check, left out."""
        out, started = [], set()
        for name, machine_id, _ in self.calls:
            if name == "start_machine":
                started.add(machine_id)
            elif name == "find_machine" and machine_id not in started:
                out.append(machine_id)
        return out


@pytest.fixture
def fly(pg_engine) -> Fly:
    return Fly(pg_engine)


def manager(fly: Fly, pg_sessions) -> PoolManager:
    return PoolManager(fly.svc, None, ProxyService(fly.svc), session_factory=pg_sessions)


async def machines(pg_sessions) -> dict:
    async with pg_sessions() as db:
        rows = (await db.execute(select(Machine.id, Machine.pool, Machine.session_id))).all()
    return {r.id: (r.pool, r.session_id) for r in rows}


async def moves(pg_sessions, machine_id) -> list[tuple]:
    async with pg_sessions() as db:
        rows = (
            await db.execute(
                select(MachineStateTransition)
                .where(MachineStateTransition.machine_id == machine_id)
                .order_by(MachineStateTransition.id)
            )
        ).scalars()
        return [(t.from_state, t.to_state) for t in rows]


@pytest.mark.parametrize(
    "answer, left",
    [
        ("started", states.ASSIGNED),
        ("stopped", states.COLD),
        (None, states.DESTROYED),
        ("destroyed", states.DESTROYED),
        (RuntimeError("Fly answered 500"), states.STARTING),
        ("hang", states.STARTING),
    ],
    ids=["started", "stopped", "404", "destroyed", "error", "timeout"],
)
async def test_each_fly_answer(pg_sessions, pg_seed, fly, monkeypatch, answer, left):
    await pg_seed(make_machine("h1", pool="hot"), make_machine("c1", pool="cold"))
    monkeypatch.setattr(pool_manager, "HOT_CHECK_SECONDS", 0.2)
    fly.answers["h1"] = answer

    view = await manager(fly, pg_sessions).create_session(ttl=600)

    assert fly.reads() == ["h1"]  # one read, for the one hot claim
    # No pooled connection is checked out during the read (nor any call).
    assert {c[2] for c in fly.calls} == {0}
    if left == states.COLD and view["machine_id"] == "h1":
        # The cold path cold-started the machine it had just found stopped.
        assert await moves(pg_sessions, "h1") == [
            ("hot", "starting"), ("starting", "cold"),
            ("cold", "starting"), ("starting", "assigned"),
        ]
        return
    expected_machine = "h1" if left == states.ASSIGNED else "c1"
    assert view["machine_id"] == expected_machine
    found = await machines(pg_sessions)
    assert found["h1"][0] == left
    assert found["h1"][1] == (view["id"] if left == states.ASSIGNED else None)
    expected_moves = [("hot", "starting")] + {
        states.ASSIGNED: [("starting", "assigned")],
        states.COLD: [("starting", "cold")],
        states.DESTROYED: [("starting", "destroyed")],
        states.STARTING: [],
    }[left]
    assert await moves(pg_sessions, "h1") == expected_moves
    if left != states.ASSIGNED:
        assert [c[0] for c in fly.calls if c[1] == "c1"][:2] == ["start_machine", "wait_for_state"]


async def test_the_outcome_is_guarded_on_the_claim(pg_sessions, pg_seed, fly):
    """Pool stop (or anyone) takes the claimed machine over during the read:
    the hot outcome is refused, nothing is assigned, and the allocation goes
    on to the next machine."""
    await pg_seed(make_machine("h1", pool="hot"), make_machine("c1", pool="cold"))

    async def take_over(machine_id):
        if machine_id != "h1":
            return
        async with pg_sessions() as db:
            result = await ops.transition_machine(
                db, "h1", states.DESTROY_QUEUE, {states.STARTING}, reason="test_takeover"
            )
            assert result.applied
            await db.commit()

    fly.during_read = take_over

    view = await manager(fly, pg_sessions).create_session(ttl=600)

    assert view["machine_id"] == "c1"
    assert (await machines(pg_sessions))["h1"] == (states.DESTROY_QUEUE, None)
    assert fly.reads() == ["h1"]
    # Read and probed (reads only), nothing sent to it.
    assert not [
        c for c in fly.calls if c[1] == "h1" and c[0] not in ("find_machine", "browser_ready")
    ]


async def show_timeouts(db) -> tuple:
    from sqlalchemy import text

    return tuple(
        [
            (await db.execute(text(f"SHOW {name}"))).scalar()
            for name in (
                "statement_timeout", "idle_in_transaction_session_timeout", "lock_timeout",
            )
        ]
    )


BOUNDED = ("10s", "10s", "5s")


@pytest.mark.parametrize("answer", ["stopped", None], ids=["stopped", "404"])
async def test_a_skips_write_carries_the_timeouts(
    pg_sessions, pg_seed, fly, monkeypatch, answer
):
    await pg_seed(make_machine("h1", pool="hot"), make_machine("c1", pool="cold"))
    fly.answers["h1"] = answer
    seen = []
    real_move, real_finalize = ops.transition_machine, ops.finalize_destroyed

    async def move_spy(db, *args, **kwargs):
        if kwargs.get("reason") == "hot_check_stopped":
            seen.append(await show_timeouts(db))
        return await real_move(db, *args, **kwargs)

    async def finalize_spy(db, *args, **kwargs):
        seen.append(await show_timeouts(db))
        return await real_finalize(db, *args, **kwargs)

    monkeypatch.setattr(ops, "transition_machine", move_spy)
    monkeypatch.setattr(ops, "finalize_destroyed", finalize_spy)

    await manager(fly, pg_sessions).create_session(ttl=600)

    assert seen == [BOUNDED]


async def test_returning_a_checked_machine_to_hot_carries_the_timeouts(
    pg_sessions, pg_seed, fly, monkeypatch
):
    await pg_seed(make_machine("h1", pool="hot"))
    seen = []
    real_move = ops.transition_machine

    async def move_spy(db, *args, **kwargs):
        if kwargs.get("reason") == pool_manager.CLIENT_GONE:
            seen.append(await show_timeouts(db))
        return await real_move(db, *args, **kwargs)

    monkeypatch.setattr(ops, "transition_machine", move_spy)

    async def gone() -> bool:
        return True

    with pytest.raises(pool_manager.ClientGone):
        await manager(fly, pg_sessions).create_session(ttl=600, is_disconnected=gone)
    for task in pool_manager.background_tasks():
        await asyncio.wait_for(task, 10)

    assert seen == [BOUNDED]
    assert (await machines(pg_sessions))["h1"] == (states.HOT, None)


@pytest.mark.parametrize("hot, requests", [(2, 2), (4, 8)])
async def test_concurrent_allocations_never_assign_one_machine(
    pg_sessions, pg_seed, fly, hot, requests
):
    ids = [f"h{i}" for i in range(hot)]
    await pg_seed(*[make_machine(m, pool="hot") for m in ids])
    pm = manager(fly, pg_sessions)

    async def request(_):
        try:
            return await pm.create_session(ttl=600)
        except NoMachines as e:
            return e

    results = await run_together(requests, request, timeout=30)

    granted = [r for r in results if isinstance(r, dict)]
    assert sorted(r["machine_id"] for r in granted) == ids
    assert len([r for r in results if isinstance(r, NoMachines)]) == requests - hot
    # Each hot allocation read its machine exactly once, and no machine was
    # read for two allocations.
    assert sorted(fly.reads()) == ids
    async with pg_sessions() as db:
        sessions = (await db.execute(select(Session.id, Session.machine_id))).all()
    assert sorted(s.machine_id for s in sessions) == ids
    found = await machines(pg_sessions)
    assert {found[s.machine_id] for s in sessions} == {
        (states.ASSIGNED, s.id) for s in sessions
    }


async def test_a_hot_and_a_cold_allocation_at_once(pg_sessions, pg_seed, fly):
    await pg_seed(make_machine("h1", pool="hot"), make_machine("c1", pool="cold"))
    pm = manager(fly, pg_sessions)

    results = await run_together(2, lambda _: pm.create_session(ttl=600), timeout=30)

    assert sorted(r["machine_id"] for r in results) == ["c1", "h1"]
    assert fly.reads() == ["h1"]
    assert [c[1] for c in fly.calls if c[0] == "start_machine"] == ["c1"]
