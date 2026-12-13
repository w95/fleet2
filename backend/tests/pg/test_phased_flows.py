"""The three-phase request flows against real Postgres (ticket 05).

Each test puts a gate at the boundary the rule under test protects: after a
commit and before a Fly call, between two Fly mutations, after a clock sample.
Fly is always a mock. ``FlyRecorder`` records every Fly call together with the
number of pooled connections checked out at that moment, which is how "no
connection is held during a Fly call" is measured (see
``test_the_connection_count_sees_an_open_session`` in test_reconciliation.py).
"""

import asyncio
import functools
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select, text, update

from app.config import settings
from app.db import operations as ops
from app.db import states
from app.db.engine import get_db
from app.db.models import (
    Machine,
    MachineStateTransition,
    PoolConfig,
    PoolEvent,
    Session,
    SessionExtension,
)
from app.main import app
from app.routers import sessions as sessions_router
from app.routers import ui
from app.services import machine_flows, pool_manager
from app.services.machine_flows import PoolPaused
from app.services.pool_manager import (
    ALREADY_ENDED,
    RELEASED,
    LockBusy,
    NoMachines,
    PoolManager,
)
from app.services.proxy_service import ProxyService
from app.workers import dead_watcher, phases, replenisher, ttl_enforcer
from tests.pg.helpers import (
    DEFAULT_TIMEOUT,
    Gate,
    backend_pid,
    gated,
    make_machine,
    run_together,
    wait_until_blocked,
)
from tests.worker_support import ago, fly, fly_service

ADMIN = {"Authorization": "Bearer admin-secret"}
KEY = {"Authorization": "Bearer k"}
SHORT = "300ms"


# ---------------------------------------------------------------------------
# Fixtures and helpers
# ---------------------------------------------------------------------------


class FlyRecorder:
    """A mocked MachineService that records ``(name, args, checked_out)`` for
    every call. ``hooks[name]`` runs after the call is recorded, before it
    returns (a gate goes here); ``fly_state`` is what a read by ID reports."""

    CALLS = (
        "create_machine", "start_machine", "stop_machine", "destroy_machine",
        "wait_for_state", "cordon", "uncordon", "set_metadata", "update_machine",
        "find_machine", "list_machines", "browser_ready",
    )

    def __init__(self, engine):
        self.engine = engine
        self.calls: list[tuple] = []
        self.hooks: dict = {}
        self.fly_state: dict[str, str] = {}
        self.created = {"id": "m_new", "private_ip": "fdaa::9", "config": {}}
        self.svc = MagicMock()
        for name in self.CALLS:
            setattr(self.svc, name, AsyncMock(side_effect=self._call(name)))

    def _call(self, name):
        async def call(*args, **kwargs):
            self.calls.append((name, args, self.engine.pool.checkedout()))
            result = {
                "create_machine": lambda: dict(self.created),
                "wait_for_state": lambda: True,
                "list_machines": lambda: [],
                "find_machine": lambda: (
                    fly(args[0], "started", started_ago=1)
                    if self.read_state(args[0]) == "started"
                    else {"id": args[0], "state": self.read_state(args[0])}
                ),
                # A running machine's browser takes a WebSocket.
                "browser_ready": lambda: self.read_state(args[0]) == "started",
            }.get(name, lambda: None)()
            hook = self.hooks.get(name)
            if hook is not None:
                await hook(*args, **kwargs)
            return result

        return call

    def read_state(self, machine_id: str) -> str:
        """What a read by ID reports: ``fly_state`` when the test set one;
        else ``stopped`` once a stop was sent (what a stop poll waits for),
        ``started`` once a start was, and ``started`` for a machine never
        touched (what a session's hot claim checks: a hot machine runs)."""
        if machine_id in self.fly_state:
            return self.fly_state[machine_id]
        for name, args, _ in reversed(self.calls):
            if name in ("start_machine", "stop_machine") and args[:1] == (machine_id,):
                return "started" if name == "start_machine" else "stopped"
        return "started"

    @property
    def names(self) -> list[str]:
        return [c[0] for c in self.calls]

    def checked_out(self) -> list[int]:
        return [c[2] for c in self.calls]


@pytest.fixture
def rec(pg_engine) -> FlyRecorder:
    return FlyRecorder(pg_engine)


@pytest.fixture
def pm(rec, pg_sessions) -> PoolManager:
    return PoolManager(
        rec.svc, MagicMock(), ProxyService(rec.svc), session_factory=pg_sessions
    )


@pytest.fixture
def proxy_domain(monkeypatch):
    monkeypatch.setattr(settings, "browser_proxy_domain", "proxy.test")


def recording_factory(pg_sessions, pids: list[int]):
    """A session factory that records each transaction's backend pid."""

    @asynccontextmanager
    async def factory():
        async with pg_sessions() as db:
            pids.append(await backend_pid(db))
            yield db

    return factory


class Crash(BaseException):
    """A process that stops: not an ``Exception``, so no handler catches it."""


async def _machine(pg_sessions, machine_id: str) -> Machine:
    async with pg_sessions() as db:
        return await db.get(Machine, machine_id)


async def _session(pg_sessions, session_id: str) -> Session:
    async with pg_sessions() as db:
        return await db.get(Session, session_id)


async def _live_session_ids(pg_sessions) -> list[str]:
    async with pg_sessions() as db:
        return list(
            await db.scalars(select(Session.id).where(Session.status == "live"))
        )


async def _events(pg_sessions, event_type: str) -> int:
    async with pg_sessions() as db:
        return await db.scalar(
            select(func.count()).select_from(PoolEvent).where(PoolEvent.event_type == event_type)
        )


def _live(session_id: str, machine_id: str, *, expires_in: float = 600) -> Session:
    now = datetime.utcnow()
    return Session(
        id=session_id,
        machine_id=machine_id,
        status="live",
        api_key="k",
        ttl=600,
        started_at=now,
        expires_at=now + timedelta(seconds=expires_in),
    )


@pytest_asyncio.fixture
async def assigned(pg_seed):
    """m1 assigned to the live session s1."""
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1", hot_since=datetime.utcnow()),
        _live("s1", "m1"),
    )


@pytest_asyncio.fixture
async def stop_client(pg_sessions, monkeypatch):
    """POST /api/ui/pool/stop with a request cleanup that rolls back: only
    what the route commits survives. Records each request's backend pid."""
    pids: list[int] = []

    async def override_get_db():
        async with pg_sessions() as db:
            pids.append(await backend_pid(db))
            try:
                yield db
            finally:
                await db.rollback()

    monkeypatch.setattr(settings, "admin_token", "admin-secret")
    # Pool stop makes no Fly call: any use of this mock fails the test.
    monkeypatch.setattr(ui, "_machine_svc", MagicMock(spec=[]))
    app.dependency_overrides[get_db] = override_get_db
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as http:
        http.pids = pids
        yield http
    app.dependency_overrides.clear()


async def pool_stop(client) -> dict:
    response = await client.post("/api/ui/pool/stop", headers=ADMIN)
    assert response.status_code == 200, response.text
    return response.json()


@pytest_asyncio.fixture
async def api(pg_sessions, pm, rec, monkeypatch):
    """The public and admin routes over the real pool manager and database."""
    pids: list[int] = []

    async def override_get_db():
        async with pg_sessions() as db:
            pids.append(await backend_pid(db))
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    monkeypatch.setattr(settings, "api_keys", "k")
    monkeypatch.setattr(settings, "admin_token", "admin-secret")
    monkeypatch.setattr(sessions_router, "_pool_manager", pm)
    monkeypatch.setattr(ui, "_pool_manager", pm)
    monkeypatch.setattr(ui, "_machine_svc", rec.svc)
    app.dependency_overrides[get_db] = override_get_db
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as http:
        http.pids = pids
        yield http
    app.dependency_overrides.clear()


async def settle(pg_sessions, task, pids, holder_pid) -> None:
    """Return once ``task`` is waiting on ``holder_pid`` or has finished."""
    try:
        await wait_until_blocked(pg_sessions, task, pids, holder_pid, timeout=3)
    except (AssertionError, asyncio.TimeoutError):
        pass


# ---------------------------------------------------------------------------
# 1. Concurrent requests, each machine assigned once
# ---------------------------------------------------------------------------


async def test_concurrent_requests_assign_each_hot_machine_once(
    pg_seed, pg_sessions, pm
):
    await pg_seed(*(make_machine(f"m{i}", pool="hot") for i in range(4)))

    async def request(i):
        try:
            return await pm.create_session(ttl=600, api_key="k")
        except NoMachines as e:
            return e

    results = await run_together(10, request)

    granted = [r for r in results if isinstance(r, dict)]
    refused = [r for r in results if isinstance(r, NoMachines)]
    assert (len(granted), len(refused)) == (4, 6)
    assert sorted(r["machine_id"] for r in granted) == ["m0", "m1", "m2", "m3"]
    for r in granted:
        machine = await _machine(pg_sessions, r["machine_id"])
        assert (machine.pool, machine.session_id) == ("assigned", r["id"])
    assert len(await _live_session_ids(pg_sessions)) == 4


async def test_concurrent_requests_cold_start_each_cold_machine_once(
    pg_seed, pg_sessions, pm, rec
):
    await pg_seed(*(make_machine(f"c{i}", pool="cold") for i in range(3)))

    async def request(i):
        try:
            return await pm.create_session(ttl=600, api_key="k")
        except NoMachines as e:
            return e

    results = await run_together(6, request)

    granted = [r for r in results if isinstance(r, dict)]
    assert len(granted) == 3
    assert sorted(r["machine_id"] for r in granted) == ["c0", "c1", "c2"]
    starts = [c[1][0] for c in rec.calls if c[0] == "start_machine"]
    assert sorted(starts) == ["c0", "c1", "c2"]


# ---------------------------------------------------------------------------
# 2. No pooled connection is checked out during a Fly call
# ---------------------------------------------------------------------------


async def test_creation_hot_path_holds_no_connection_during_fly_calls(
    pg_seed, pm, rec
):
    await pg_seed(make_machine("m1", pool="hot"))

    await pm.create_session(ttl=600, api_key="k")

    # The hot claim's read from Fly and its readiness probe included.
    assert rec.names == [
        "find_machine", "browser_ready", "uncordon", "set_metadata", "set_metadata",
    ]
    assert rec.checked_out() == [0, 0, 0, 0, 0]


async def test_creation_cold_path_holds_no_connection_during_fly_calls(
    pg_seed, pm, rec
):
    await pg_seed(make_machine("m1", pool="cold"))

    await pm.create_session(ttl=600, api_key="k")

    assert rec.names == [
        "start_machine", "wait_for_state", "browser_ready",
        "uncordon", "set_metadata", "set_metadata",
    ]
    assert rec.checked_out() == [0] * 6


async def test_release_holds_no_connection_during_fly_calls(assigned, pm, rec):
    await pm.release_session("s1")

    assert rec.names == ["cordon", "stop_machine", "find_machine"]
    assert rec.checked_out() == [0, 0, 0]


async def test_the_ttl_enforcer_holds_no_connection_during_fly_calls(
    pg_seed, pg_sessions, pm, rec
):
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"),
        _live("s1", "m1", expires_in=-5),
    )

    ended = await ttl_enforcer.run_once(pm, pg_sessions)

    assert ended == ["s1"]
    assert rec.names == ["cordon", "stop_machine", "find_machine"]
    assert rec.checked_out() == [0, 0, 0]


async def test_the_replenisher_holds_no_connection_during_fly_calls(
    pg_seed, pg_sessions, rec, proxy_domain, monkeypatch
):
    async with pg_sessions() as db:
        await db.execute(
            update(PoolConfig).values(desired_pool_size=2, warm_pool_min=1, max_burst_size=1)
        )
        await db.commit()
    await pg_seed(make_machine("c1", pool="cold"))

    real_sleep = asyncio.sleep

    async def no_sleep(seconds):
        await real_sleep(0)

    # The 1s pause between machines; the module's own view of asyncio only.
    monkeypatch.setattr(replenisher, "asyncio", SimpleNamespace(sleep=no_sleep))

    await replenisher.run_once(rec.svc, pg_sessions)

    names = rec.names
    # Creation: create, wait for boot, stop, poll, DOMAIN update, final read.
    assert names[:2] == ["create_machine", "wait_for_state"]
    assert "stop_machine" in names and "update_machine" in names
    # Warm-up: start, wait, then the readiness probe, with nothing
    # checked out like every Fly call.
    assert names[-3:] == ["start_machine", "wait_for_state", "browser_ready"]
    assert set(names) >= {
        "create_machine", "wait_for_state", "stop_machine", "find_machine",
        "update_machine", "start_machine",
    }
    assert set(rec.checked_out()) == {0}
    assert (await _machine(pg_sessions, "m_new")).pool == "cold"
    assert (await _machine(pg_sessions, "c1")).pool == "hot"


async def test_delete_holds_no_connection_during_its_fly_calls(assigned, api, rec):
    """The route reads the session for the ownership check with get_db and
    ends that transaction before the flow: nothing is checked out during any
    Fly call."""
    response = await api.delete("/sessions/s1", headers=KEY)

    assert response.json() == {"status": "released", "stop_confirmed": True}
    assert rec.names == ["cordon", "stop_machine", "find_machine"]
    assert rec.checked_out() == [0, 0, 0]


async def test_post_sessions_holds_no_connection_during_its_fly_calls(
    pg_seed, api, rec
):
    await pg_seed(make_machine("m1", pool="cold"))

    response = await api.post("/sessions", json={"ttl": 300}, headers=KEY)

    assert response.status_code == 200, response.text
    assert set(rec.checked_out()) == {0}
    assert rec.names[:2] == ["start_machine", "wait_for_state"]


async def test_admin_actions_hold_no_connection_during_their_fly_calls(
    pg_seed, api, rec
):
    await pg_seed(make_machine("h1", pool="hot"), make_machine("c1", pool="cold"))

    stopped = await api.post("/api/ui/machines/h1/stop", headers=ADMIN)
    started = await api.post("/api/ui/machines/c1/start", headers=ADMIN)

    assert (stopped.json(), started.json()) == ({"status": "stopped"}, {"status": "started"})
    assert rec.names == [
        "cordon", "stop_machine", "find_machine", "start_machine", "wait_for_state",
        "browser_ready",
    ]
    assert set(rec.checked_out()) == {0}


# ---------------------------------------------------------------------------
# 3. Allocation and pool stop are serialised through the configuration row
# ---------------------------------------------------------------------------


async def test_an_allocation_holding_the_shared_lock_makes_pool_stop_wait(
    pg_seed, pg_sessions, rec, stop_client, monkeypatch
):
    """Gated after the session insert, before the commit: the allocation holds
    the shared configuration lock. Pool stop waits for it, then ends the
    session the allocation committed and queues its machine."""
    await pg_seed(make_machine("m1", pool="hot"))
    gate = Gate()
    allocation_pids: list[int] = []
    monkeypatch.setattr(
        ops, "insert_live_session", gated(ops.insert_live_session, after=gate)
    )
    # Registration is held until pool stop has answered: whether it ran
    # before or after pool stop's commit would otherwise be a race.
    registration = Gate()
    monkeypatch.setattr(
        pool_manager,
        "register_traffic",
        gated(pool_manager.register_traffic, before=registration),
    )
    pm = PoolManager(
        rec.svc, MagicMock(), ProxyService(rec.svc),
        session_factory=recording_factory(pg_sessions, allocation_pids),
    )

    allocation = asyncio.create_task(pm.create_session(ttl=600, api_key="k"))
    stop = None
    try:
        await gate.reached()
        stop = asyncio.create_task(pool_stop(stop_client))
        await wait_until_blocked(pg_sessions, stop, stop_client.pids, allocation_pids[-1])
        gate.open()
        stopped = await asyncio.wait_for(stop, DEFAULT_TIMEOUT)
        registration.open()
        # Pool stop ended the session before it could be handed out.
        with pytest.raises(pool_manager.AllocationFailed, match="taken over"):
            await asyncio.wait_for(allocation, DEFAULT_TIMEOUT)
    finally:
        allocation.cancel()
        if stop is not None:
            stop.cancel()

    # The session was committed before pool stop got the lock, so pool stop
    # saw it and ended it.
    assert stopped["sessions_ended"] == 1 and stopped["machines_queued"] == 1
    async with pg_sessions() as db:
        session = (await db.scalars(select(Session))).one()
    assert (session.status, session.release_reason) == ("released", "pool_stopped")
    machine = await _machine(pg_sessions, "m1")
    assert (machine.pool, machine.session_id) == ("destroy_queue", None)
    assert await _live_session_ids(pg_sessions) == []
    # Nothing was sent to the machine pool stop had taken; the hot claim's
    # read came before, with no connection held.
    assert rec.calls == [("find_machine", ("m1",), 0), ("browser_ready", ("m1",), 0)]


async def test_an_allocation_after_pool_stop_commits_is_refused(
    pg_seed, pg_sessions, pm, rec, stop_client
):
    await pg_seed(make_machine("m1", pool="hot"), make_machine("c1", pool="cold"))
    await pool_stop(stop_client)
    # Pool stop queued everything; give the allocation machines it could use.
    async with pg_sessions() as db:
        await db.execute(update(Machine).values(pool="hot"))
        await db.commit()

    with pytest.raises(PoolPaused):
        await pm.create_session(ttl=600, api_key="k")

    assert await _live_session_ids(pg_sessions) == []
    assert rec.calls == []
    assert {m.pool for m in [await _machine(pg_sessions, i) for i in ("m1", "c1")]} == {"hot"}


# ---------------------------------------------------------------------------
# 4. Pool stop during an in-flight cold start and an in-flight creation
# ---------------------------------------------------------------------------


async def test_pool_stop_after_the_cold_claim_commits_and_before_the_start(
    pg_seed, pg_sessions, pm, rec, stop_client, monkeypatch
):
    await pg_seed(make_machine("m1", pool="cold"))
    gate = Gate()
    monkeypatch.setattr(
        pool_manager, "start_claimed", gated(machine_flows.start_claimed, before=gate)
    )

    request = asyncio.create_task(pm.create_session(ttl=600, api_key="k"))
    try:
        await gate.reached()
        assert (await _machine(pg_sessions, "m1")).pool == "starting"
        await pool_stop(stop_client)
        gate.open()
        with pytest.raises(PoolPaused):
            await asyncio.wait_for(request, DEFAULT_TIMEOUT)
    finally:
        request.cancel()

    assert (await _machine(pg_sessions, "m1")).pool == "destroy_queue"
    assert await _live_session_ids(pg_sessions) == []
    # Nothing at all was sent to Fly after the takeover.
    assert rec.calls == []


async def test_pool_stop_after_the_start_returns_and_before_phase_three(
    pg_seed, pg_sessions, pm, rec, stop_client, monkeypatch
):
    await pg_seed(make_machine("m1", pool="cold"))
    gate = Gate()
    monkeypatch.setattr(
        machine_flows, "start_and_wait", gated(machine_flows.start_and_wait, after=gate)
    )

    request = asyncio.create_task(pm.create_session(ttl=600, api_key="k"))
    try:
        await gate.reached()
        assert rec.names == ["start_machine", "wait_for_state", "browser_ready"]
        await pool_stop(stop_client)
        gate.open()
        with pytest.raises(PoolPaused):
            await asyncio.wait_for(request, DEFAULT_TIMEOUT)
    finally:
        request.cancel()

    machine = await _machine(pg_sessions, "m1")
    assert (machine.pool, machine.session_id) == ("destroy_queue", None)
    assert await _live_session_ids(pg_sessions) == []
    # No uncordon, no metadata, nothing after the takeover.
    assert rec.names == ["start_machine", "wait_for_state", "browser_ready"]


async def test_pool_stop_after_a_creation_registers_and_before_its_stop(
    pg_sessions, rec, stop_client, proxy_domain, monkeypatch
):
    gate = Gate()
    monkeypatch.setattr(replenisher, "_set_up", gated(replenisher._set_up, before=gate))

    creation = asyncio.create_task(
        replenisher.create_machine(pg_sessions, rec.svc, "iad", "img:1")
    )
    try:
        await gate.reached()
        assert (await _machine(pg_sessions, "m_new")).pool == "provisioning"
        await pool_stop(stop_client)
        gate.open()
        outcome = await asyncio.wait_for(creation, DEFAULT_TIMEOUT)
    finally:
        creation.cancel()

    assert outcome == replenisher.INCOMPLETE
    assert (await _machine(pg_sessions, "m_new")).pool == "destroy_queue"
    # Only the create: no stop, no update, not even a read after the takeover.
    assert rec.names == ["create_machine"]


# ---------------------------------------------------------------------------
# 5. A takeover between two Fly mutations of one flow
# ---------------------------------------------------------------------------


async def _take_over(pg_sessions, machine_id, from_state):
    async with pg_sessions() as db:
        result = await ops.transition_machine(
            db, machine_id, states.DESTROY_QUEUE, {from_state}, reason="takeover"
        )
        await db.commit()
    assert result.applied, result


async def test_release_taken_over_between_the_cordon_and_the_stop(
    assigned, pg_sessions, pm, rec
):
    gate = Gate()
    rec.hooks["cordon"] = lambda *a: gate.wait()

    release = asyncio.create_task(pm.release_session("s1"))
    try:
        await gate.reached()
        await _take_over(pg_sessions, "m1", states.STOPPING)
        gate.open()
        result = await asyncio.wait_for(release, DEFAULT_TIMEOUT)
    finally:
        release.cancel()

    assert (result.outcome, result.machine) == (RELEASED, machine_flows.TAKEN_OVER)
    assert rec.names == ["cordon"]
    assert (await _machine(pg_sessions, "m1")).pool == "destroy_queue"


async def test_registration_taken_over_between_the_uncordon_and_the_metadata(
    pg_seed, pg_sessions, pm, rec
):
    await pg_seed(make_machine("m1", pool="hot"))
    gate = Gate()
    rec.hooks["uncordon"] = lambda *a: gate.wait()

    request = asyncio.create_task(pm.create_session(ttl=600, api_key="k"))
    try:
        await gate.reached()
        (session_id,) = await _live_session_ids(pg_sessions)
        released = await pm.release_session(session_id)
        assert released.machine == machine_flows.COLD
        gate.open()
        # The session was ended by the release: it is not handed out.
        with pytest.raises(pool_manager.AllocationFailed, match="taken over"):
            await asyncio.wait_for(request, DEFAULT_TIMEOUT)
    finally:
        request.cancel()

    assert "set_metadata" not in rec.names
    assert rec.names[:4] == ["find_machine", "browser_ready", "uncordon", "cordon"]
    assert (await _machine(pg_sessions, "m1")).pool == "cold"


async def test_creation_taken_over_between_the_stop_and_the_domain_update(
    pg_sessions, rec, proxy_domain
):
    gate = Gate()
    reads = []

    async def after_first_read(*args):
        reads.append(args)
        if len(reads) == 1:
            await gate.wait()

    rec.hooks["find_machine"] = after_first_read

    creation = asyncio.create_task(
        replenisher.create_machine(pg_sessions, rec.svc, "iad", "img:1")
    )
    try:
        await gate.reached()
        assert "stop_machine" in rec.names
        await _take_over(pg_sessions, "m_new", states.PROVISIONING)
        gate.open()
        outcome = await asyncio.wait_for(creation, DEFAULT_TIMEOUT)
    finally:
        creation.cancel()

    assert outcome == replenisher.INCOMPLETE
    assert "update_machine" not in rec.names
    assert (await _machine(pg_sessions, "m_new")).pool == "destroy_queue"


# ---------------------------------------------------------------------------
# 6, 7. Stale sessions and double releases
# ---------------------------------------------------------------------------


async def test_release_of_a_stale_session_sends_no_fly_call_and_leaves_the_machine(
    pg_seed, pg_sessions, pm, rec
):
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s_other"),
        _live("s_other", "m1"),
        _live("s_stale", "m1"),
    )
    before = await _machine(pg_sessions, "m1")

    result = await pm.release_session("s_stale")

    assert (result.outcome, result.machine) == (RELEASED, None)
    assert rec.calls == []
    after = await _machine(pg_sessions, "m1")
    assert (after.pool, after.generation, after.session_id, after.state_changed_at) == (
        before.pool, before.generation, before.session_id, before.state_changed_at,
    )
    assert (await _session(pg_sessions, "s_stale")).status == "released"
    assert (await _session(pg_sessions, "s_other")).status == "live"


async def test_two_releases_of_one_session_stop_once_and_record_one_event(
    assigned, pg_sessions, pm, rec
):
    results = await run_together(2, lambda i: pm.release_session("s1"))

    assert sorted(r.outcome for r in results) == [ALREADY_ENDED, RELEASED]
    assert rec.names.count("stop_machine") == 1
    assert await _events(pg_sessions, "session_released") == 1
    assert (await _machine(pg_sessions, "m1")).pool == "cold"


# ---------------------------------------------------------------------------
# 8. provisioning and stopping cannot be claimed; cold only after stopped
# ---------------------------------------------------------------------------


async def test_provisioning_and_stopping_machines_cannot_be_claimed(
    pg_seed, pg_sessions, pm, rec
):
    await pg_seed(
        make_machine("p1", pool="provisioning"), make_machine("t1", pool="stopping")
    )

    async with pg_sessions() as db:
        assert await ops.claim_hot_machine(db) is None
        assert await ops.claim_cold_machine(db) is None
        await db.rollback()
    with pytest.raises(NoMachines):
        await pm.create_session(ttl=600, api_key="k")

    assert rec.calls == []
    assert (await _machine(pg_sessions, "p1")).pool == "provisioning"
    assert (await _machine(pg_sessions, "t1")).pool == "stopping"


async def test_release_writes_cold_only_after_fly_reports_stopped(
    assigned, pg_sessions, pm, rec
):
    gate = Gate()
    reads = []

    async def after_first_read(*args):
        reads.append(args)
        if len(reads) == 1:
            await gate.wait()

    rec.fly_state["m1"] = "stopping"
    rec.hooks["find_machine"] = after_first_read

    release = asyncio.create_task(pm.release_session("s1"))
    try:
        await gate.reached()
        # The stop was sent and Fly says stopping: not cold.
        assert (await _machine(pg_sessions, "m1")).pool == "stopping"
        rec.fly_state["m1"] = "stopped"
        gate.open()
        result = await asyncio.wait_for(release, DEFAULT_TIMEOUT)
    finally:
        release.cancel()

    assert result.machine == machine_flows.COLD
    assert (await _machine(pg_sessions, "m1")).pool == "cold"
    assert len(reads) >= 2


async def test_creation_writes_cold_only_after_fly_reports_stopped(
    pg_sessions, rec
):
    gate = Gate()
    reads = []

    async def after_first_read(*args):
        reads.append(args)
        if len(reads) == 1:
            await gate.wait()

    rec.fly_state["m_new"] = "stopping"
    rec.hooks["find_machine"] = after_first_read

    creation = asyncio.create_task(
        replenisher.create_machine(pg_sessions, rec.svc, "iad", "img:1")
    )
    try:
        await gate.reached()
        assert (await _machine(pg_sessions, "m_new")).pool == "provisioning"
        rec.fly_state["m_new"] = "stopped"
        gate.open()
        outcome = await asyncio.wait_for(creation, DEFAULT_TIMEOUT)
    finally:
        creation.cancel()

    assert outcome == replenisher.CREATED
    assert (await _machine(pg_sessions, "m_new")).pool == "cold"


# ---------------------------------------------------------------------------
# 9. A creation that loses to orphan adoption
# ---------------------------------------------------------------------------


async def _adopt_row(db, machine_id):
    assert await ops.insert_machine_if_absent(
        db, machine_id=machine_id, fly_app="fleet-browsers-test", region="iad",
        size="shared-cpu-2x", image="img", pool="destroy_queue",
    )


async def test_a_creation_that_loses_to_adoption_provisions_nothing_and_deletes_nothing(
    pg_sessions, rec, proxy_domain
):
    async def adopt_first(*args, **kwargs):
        async with pg_sessions() as db:
            await _adopt_row(db, "m_new")
            await db.commit()

    rec.hooks["create_machine"] = adopt_first

    outcome = await replenisher.create_machine(pg_sessions, rec.svc, "iad", "img:1")

    assert outcome == replenisher.ADOPTED
    assert rec.names == ["create_machine"]
    adopted = await _machine(pg_sessions, "m_new")
    assert (adopted.pool, adopted.generation) == ("destroy_queue", 0)


async def test_a_registration_waiting_on_an_uncommitted_adoption_gives_way(
    pg_sessions, rec
):
    """The adoption has inserted its row and not committed: the registration
    waits for it, then finds the row and provisions nothing."""
    registration_pids: list[int] = []
    adopting = pg_sessions()
    await adopting.__aenter__()
    try:
        holder = await backend_pid(adopting)
        await _adopt_row(adopting, "m_new")
        creation = asyncio.create_task(
            replenisher.create_machine(
                recording_factory(pg_sessions, registration_pids), rec.svc, "iad", "img:1"
            )
        )
        await wait_until_blocked(pg_sessions, creation, registration_pids, holder)
        await adopting.commit()
        outcome = await asyncio.wait_for(creation, DEFAULT_TIMEOUT)
    finally:
        await adopting.__aexit__(None, None, None)

    assert outcome == replenisher.ADOPTED
    assert rec.names == ["create_machine"]
    assert (await _machine(pg_sessions, "m_new")).pool == "destroy_queue"


# ---------------------------------------------------------------------------
# 10. An extend between the enforcer's scan and its release
# ---------------------------------------------------------------------------


async def test_an_extend_between_the_scan_and_the_release_keeps_the_session_alive(
    pg_seed, pg_sessions, rec, monkeypatch
):
    """The session expires 1.5s from now. The extend writes its new expiry and
    holds the session lock, uncommitted. The enforcer's scan, after the old
    expiry, still sees the committed old value; its release then waits on the
    lock, and under it must see the extension and leave the session alone."""
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"),
        _live("s1", "m1", expires_in=1.5),
    )
    gate = Gate()
    extend_pids: list[int] = []
    enforcer_pids: list[int] = []
    monkeypatch.setattr(
        ops,
        "create_session_extension",
        gated(ops.create_session_extension, after=gate),
    )
    extender = PoolManager(
        rec.svc, MagicMock(), MagicMock(),
        session_factory=recording_factory(pg_sessions, extend_pids),
    )
    enforcer_pm = PoolManager(
        rec.svc, MagicMock(), MagicMock(),
        session_factory=recording_factory(pg_sessions, enforcer_pids),
    )

    extend = asyncio.create_task(extender.extend_session("s1", 300))
    enforcer = None
    try:
        await gate.reached()
        # Past the old expiry: the scan will list the session.
        await asyncio.sleep(1.8)
        async with pg_sessions() as db:
            committed = (await db.get(Session, "s1")).expires_at
        assert committed <= datetime.utcnow()
        enforcer = asyncio.create_task(ttl_enforcer.run_once(enforcer_pm, pg_sessions))
        await wait_until_blocked(pg_sessions, enforcer, enforcer_pids, extend_pids[-1])
        gate.open()
        extended = await asyncio.wait_for(extend, DEFAULT_TIMEOUT)
        ended = await asyncio.wait_for(enforcer, DEFAULT_TIMEOUT)
    finally:
        extend.cancel()
        if enforcer is not None:
            enforcer.cancel()

    assert extended["ttl"] == 900
    assert ended == []
    session = await _session(pg_sessions, "s1")
    assert (session.status, session.ttl) == ("live", 900)
    assert (await _machine(pg_sessions, "m1")).pool == "assigned"
    assert rec.calls == []
    assert await _events(pg_sessions, "session_released") == 0


async def test_an_extend_that_commits_first_records_its_extension(
    pg_seed, pg_sessions, pm
):
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"), _live("s1", "m1")
    )

    await pm.extend_session("s1", 300)

    async with pg_sessions() as db:
        rows = list(await db.scalars(select(SessionExtension)))
    assert [(r.session_id, r.extended_by) for r in rows] == [("s1", 300)]


async def test_an_extend_racing_a_release_does_not_extend_the_released_session(
    assigned, pg_sessions, pm, rec, monkeypatch
):
    """The release holds the session lock, uncommitted, with the session
    already ended. The extend waits on the same lock and, once the release
    commits, finds the session not live. Without the lock it would read the
    committed ``live`` row and extend a session that is over."""
    gate = Gate()
    release_pids: list[int] = []
    extend_pids: list[int] = []
    monkeypatch.setattr(
        ops, "record_pool_event", gated(ops.record_pool_event, after=gate)
    )
    releaser = PoolManager(
        rec.svc, MagicMock(), ProxyService(rec.svc),
        session_factory=recording_factory(pg_sessions, release_pids),
    )
    extender = PoolManager(
        rec.svc, MagicMock(), MagicMock(),
        session_factory=recording_factory(pg_sessions, extend_pids),
    )

    release = asyncio.create_task(releaser.release_session("s1"))
    extend = None
    try:
        await gate.reached()
        extend = asyncio.create_task(extender.extend_session("s1", 300))
        await wait_until_blocked(pg_sessions, extend, extend_pids, release_pids[-1])
        gate.open()
        await asyncio.wait_for(release, DEFAULT_TIMEOUT)
        with pytest.raises(ValueError, match="not found or not live"):
            await asyncio.wait_for(extend, DEFAULT_TIMEOUT)
    finally:
        release.cancel()
        if extend is not None:
            extend.cancel()

    session = await _session(pg_sessions, "s1")
    assert (session.status, session.ttl) == ("released", 600)
    async with pg_sessions() as db:
        assert await db.scalar(select(func.count()).select_from(SessionExtension)) == 0


# ---------------------------------------------------------------------------
# 11. The TTL enforcer against pool stop: no deadlock
# ---------------------------------------------------------------------------


async def test_the_ttl_enforcer_and_pool_stop_do_not_deadlock(
    pg_seed, pg_sessions, rec, stop_client, caplog
):
    """Two expired sessions. The enforcer takes s2 first (it expired first);
    pool stop locks sessions in ID order, s1 then s2. Held after the
    enforcer's first release, before its second. One transaction around the
    loop would still hold s2 and wait for s1 while pool stop holds s1 and
    waits for s2: a deadlock. Each release being its own transaction, there
    is no such window."""
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"),
        _live("s1", "m1", expires_in=-10),
        make_machine("m2", pool="assigned", session_id="s2"),
        _live("s2", "m2", expires_in=-20),
    )
    gate = Gate()
    enforcer_pids: list[int] = []
    manager = PoolManager(
        rec.svc, MagicMock(), MagicMock(),
        session_factory=recording_factory(pg_sessions, enforcer_pids),
    )
    original = manager.begin_release
    seen = []

    async def held_after_the_first(session_id, *args, **kwargs):
        result = await original(session_id, *args, **kwargs)
        seen.append(session_id)
        if len(seen) == 1:
            await gate.wait()
        return result

    manager.begin_release = held_after_the_first
    caplog.set_level(logging.ERROR)

    enforcer = asyncio.create_task(ttl_enforcer.run_once(manager, pg_sessions))
    stop = None
    try:
        await gate.reached()
        assert seen == ["s2"]
        stop = asyncio.create_task(pool_stop(stop_client))
        await settle(pg_sessions, stop, stop_client.pids, enforcer_pids[-1])
        gate.open()
        ended, stopped = await asyncio.wait_for(
            asyncio.gather(enforcer, stop), DEFAULT_TIMEOUT
        )
    finally:
        enforcer.cancel()
        if stop is not None:
            stop.cancel()

    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == []
    assert stopped["status"] == "paused"
    # s2 was the enforcer's; pool stop got s1 before the enforcer reached it.
    assert ended == ["s2"]
    s1, s2 = await _session(pg_sessions, "s1"), await _session(pg_sessions, "s2")
    assert (s1.status, s1.release_reason) == ("released", "pool_stopped")
    assert (s2.status, s2.release_reason) == ("released", "ttl_expired")
    for machine_id in ("m1", "m2"):
        assert (await _machine(pg_sessions, machine_id)).pool == "destroy_queue"
    # m2's stop found its claim taken over by pool stop: nothing was sent.
    assert rec.calls == []


# ---------------------------------------------------------------------------
# 12. A process that stops after phase 1: the dead watcher recovers the row
# ---------------------------------------------------------------------------


async def _crash_cold_start(pg_seed, pg_sessions, pm, rec):
    await pg_seed(make_machine("m1", pool="cold"))
    rec.hooks["start_machine"] = _crash
    with pytest.raises(Crash):
        await pm.create_session(ttl=600, api_key="k")
    return "m1"


async def _crash_warm_up(pg_seed, pg_sessions, pm, rec):
    await pg_seed(make_machine("m1", pool="cold"))
    rec.hooks["start_machine"] = _crash
    with pytest.raises(Crash):
        await replenisher.warm_up(pg_sessions, rec.svc)
    return "m1"


async def _crash_admin_start(pg_seed, pg_sessions, pm, rec):
    await pg_seed(make_machine("m1", pool="cold"))
    rec.hooks["start_machine"] = _crash
    with pytest.raises(Crash):
        await pm.admin_start_machine("m1")
    return "m1"


async def _crash_creation(pg_seed, pg_sessions, pm, rec):
    rec.hooks["wait_for_state"] = _crash
    with pytest.raises(Crash):
        await replenisher.create_machine(pg_sessions, rec.svc, "iad", "img:1")
    return "m_new"


async def _crash_release(pg_seed, pg_sessions, pm, rec):
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"), _live("s1", "m1")
    )
    rec.hooks["cordon"] = _crash
    with pytest.raises(Crash):
        await pm.release_session("s1")
    return "m1"


async def _crash_admin_stop(pg_seed, pg_sessions, pm, rec):
    await pg_seed(make_machine("m1", pool="hot"))
    rec.hooks["cordon"] = _crash
    with pytest.raises(Crash):
        await pm.admin_stop_machine("m1")
    return "m1"


async def _crash(*args, **kwargs):
    raise Crash()


# flow, the state it leaves behind, what Fly says, where the watcher puts it
CRASHES = [
    pytest.param(_crash_cold_start, "starting", "started", "hot", id="cold-start"),
    pytest.param(_crash_warm_up, "starting", "started", "hot", id="warm-up"),
    pytest.param(_crash_admin_start, "starting", "started", "hot", id="admin-start"),
    pytest.param(
        _crash_creation, "provisioning", "started", "destroy_queue", id="creation"
    ),
    pytest.param(_crash_release, "stopping", "stopped", "cold", id="release"),
    pytest.param(_crash_admin_stop, "stopping", "stopped", "cold", id="admin-stop"),
]


@pytest.mark.parametrize("flow, left_in, fly_state, recovered_to", CRASHES)
async def test_a_row_left_in_flight_is_left_alone_before_the_deadline_and_recovered_past_it(
    pg_seed, pg_sessions, pm, rec, proxy_domain, flow, left_in, fly_state, recovered_to
):
    machine_id = await flow(pg_seed, pg_sessions, pm, rec)
    stuck = await _machine(pg_sessions, machine_id)
    assert stuck.pool == left_in
    watcher_svc = fly_service([fly(machine_id, fly_state)])

    await dead_watcher.run_once(watcher_svc, pg_sessions)

    # Young: it belongs to whoever moved it there.
    untouched = await _machine(pg_sessions, machine_id)
    assert (untouched.pool, untouched.generation) == (left_in, stuck.generation)
    watcher_svc.stop_machine.assert_not_called()
    watcher_svc.destroy_machine.assert_not_called()

    async with pg_sessions() as db:
        await db.execute(
            update(Machine)
            .where(Machine.id == machine_id)
            .values(state_changed_at=ago(phases.deadline_for(left_in) + 60))
        )
        await db.commit()

    await dead_watcher.run_once(watcher_svc, pg_sessions)

    assert (await _machine(pg_sessions, machine_id)).pool == recovered_to


# ---------------------------------------------------------------------------
# Lock waits that run out: 503, nothing half-applied
# ---------------------------------------------------------------------------


@pytest.fixture
def short_lock_wait(monkeypatch):
    patched = functools.partial(ops.set_lock_timeout, timeout=SHORT)
    monkeypatch.setattr(ops, "set_lock_timeout", patched)
    monkeypatch.setattr(machine_flows, "set_lock_timeout", patched)


@asynccontextmanager
async def holding(pg_sessions, statement):
    """Another connection holding the rows ``statement`` locks."""
    async with pg_sessions() as holder:
        await holder.execute(statement)
        yield
        await holder.rollback()


def lock_session_row(session_id):
    return select(Session.id).where(Session.id == session_id).with_for_update()


def lock_config_row():
    return select(PoolConfig.id).where(PoolConfig.id == 1).with_for_update()


async def test_a_release_that_cannot_get_the_session_lock_answers_503_and_changes_nothing(
    assigned, pg_sessions, api, rec, short_lock_wait
):
    async with holding(pg_sessions, lock_session_row("s1")):
        # Bounded: a request that did not give up would wait for the holder.
        response = await asyncio.wait_for(api.delete("/sessions/s1", headers=KEY), 5)

    assert response.status_code == 503
    assert (await _session(pg_sessions, "s1")).status == "live"
    assert (await _machine(pg_sessions, "m1")).pool == "assigned"
    assert rec.calls == []
    assert await _events(pg_sessions, "session_released") == 0
    # Retryable: it works once the lock is free.
    assert (await api.delete("/sessions/s1", headers=KEY)).json() == {
        "status": "released", "stop_confirmed": True,
    }


async def test_the_pool_manager_raises_lock_busy_on_a_release_that_times_out(
    assigned, pg_sessions, pm, short_lock_wait
):
    async with holding(pg_sessions, lock_session_row("s1")):
        with pytest.raises(LockBusy):
            await asyncio.wait_for(pm.release_session("s1"), 5)


async def test_an_extend_that_cannot_get_the_session_lock_answers_503_and_changes_nothing(
    assigned, pg_sessions, api, short_lock_wait
):
    async with holding(pg_sessions, lock_session_row("s1")):
        response = await asyncio.wait_for(
            api.patch("/sessions/s1/extend", json={"extend_by": 300}, headers=KEY), 5
        )

    assert response.status_code == 503
    assert (await _session(pg_sessions, "s1")).ttl == 600
    async with pg_sessions() as db:
        assert await db.scalar(select(func.count()).select_from(SessionExtension)) == 0
    assert (
        await api.patch("/sessions/s1/extend", json={"extend_by": 300}, headers=KEY)
    ).status_code == 200


async def test_a_create_that_cannot_get_the_configuration_lock_answers_503_and_changes_nothing(
    pg_seed, pg_sessions, api, rec, short_lock_wait
):
    await pg_seed(make_machine("m1", pool="hot"))
    async with holding(pg_sessions, lock_config_row()):
        response = await asyncio.wait_for(
            api.post("/sessions", json={"ttl": 300}, headers=KEY), 5
        )

    assert response.status_code == 503
    assert (await _machine(pg_sessions, "m1")).pool == "hot"
    assert await _live_session_ids(pg_sessions) == []
    assert rec.calls == []
    assert (await api.post("/sessions", json={"ttl": 300}, headers=KEY)).status_code == 200


async def test_a_cold_start_phase_three_that_times_out_leaves_the_machine_starting(
    pg_seed, pg_sessions, pm, rec, short_lock_wait
):
    """The configuration lock is taken between the claim and phase 3 (an
    exclusive holder, as pool stop would): phase 3 gives up, rolls back and
    writes nothing; the machine stays starting for the dead watcher."""
    await pg_seed(make_machine("m1", pool="cold"))
    holder = pg_sessions()
    await holder.__aenter__()

    async def lock_after_the_start(*args, **kwargs):
        await holder.execute(lock_config_row())

    rec.hooks["wait_for_state"] = lock_after_the_start
    try:
        with pytest.raises(LockBusy):
            await asyncio.wait_for(pm.create_session(ttl=600, api_key="k"), 5)
    finally:
        await holder.rollback()
        await holder.__aexit__(None, None, None)

    assert (await _machine(pg_sessions, "m1")).pool == "starting"
    assert await _live_session_ids(pg_sessions) == []


# ---------------------------------------------------------------------------
# Generation guards: the same state with a new generation is not the claim
# ---------------------------------------------------------------------------


async def _move(pg_sessions, machine_id, to_state, from_state, **kwargs):
    async with pg_sessions() as db:
        result = await ops.transition_machine(
            db, machine_id, to_state, {from_state}, reason="rebind", **kwargs
        )
        await db.commit()
    assert result.applied, result


async def _transition_log(pg_sessions, machine_id) -> list[tuple]:
    async with pg_sessions() as db:
        rows = await db.scalars(
            select(MachineStateTransition)
            .where(MachineStateTransition.machine_id == machine_id)
            .order_by(MachineStateTransition.id)
        )
        return [(t.from_state, t.to_state, t.reason) for t in rows]


async def test_release_phase_three_is_refused_when_the_row_was_reclaimed_while_stopping(
    assigned, pg_sessions, pm, rec
):
    """Gated inside the poll. Another actor re-claims the row stopping ->
    stopping (as the watcher's retry_stop does): same state, new generation.
    Fly then reports stopped, but that stop is no longer this release's."""
    gate = Gate()
    reads = []

    async def after_first_read(*args):
        reads.append(args)
        if len(reads) == 1:
            await gate.wait()

    rec.fly_state["m1"] = "stopping"
    rec.hooks["find_machine"] = after_first_read

    release = asyncio.create_task(pm.release_session("s1"))
    try:
        await gate.reached()
        claimed = (await _machine(pg_sessions, "m1")).generation
        await _move(pg_sessions, "m1", states.STOPPING, states.STOPPING)
        rec.fly_state["m1"] = "stopped"
        gate.open()
        result = await asyncio.wait_for(release, DEFAULT_TIMEOUT)
    finally:
        release.cancel()

    # Fly did report it stopped: the stop is confirmed, the row is not ours.
    assert (result.outcome, result.machine) == (RELEASED, machine_flows.STOPPED_TAKEN_OVER)
    assert result.stop_confirmed is True
    machine = await _machine(pg_sessions, "m1")
    assert (machine.pool, machine.generation) == ("stopping", claimed + 1)
    assert ("stopping", "cold", "session_released: user_release") not in (
        await _transition_log(pg_sessions, "m1")
    )


async def test_cold_start_phase_three_is_refused_when_the_row_was_reset_and_reclaimed(
    pg_seed, pg_sessions, pm, rec, monkeypatch
):
    """Start A stalls; the machine goes back to cold and is claimed again by
    start B (starting, new generation); A's result arrives. A must not bind
    its session to a machine that is B's."""
    await pg_seed(make_machine("m1", pool="cold"))
    gate = Gate()
    monkeypatch.setattr(
        machine_flows, "start_and_wait", gated(machine_flows.start_and_wait, after=gate)
    )

    request = asyncio.create_task(pm.create_session(ttl=600, api_key="k"))
    try:
        await gate.reached()
        claimed = (await _machine(pg_sessions, "m1")).generation
        await _move(pg_sessions, "m1", states.COLD, states.STARTING)
        await _move(pg_sessions, "m1", states.STARTING, states.COLD)
        gate.open()
        with pytest.raises(NoMachines):
            await asyncio.wait_for(request, DEFAULT_TIMEOUT)
    finally:
        request.cancel()

    machine = await _machine(pg_sessions, "m1")
    assert (machine.pool, machine.session_id, machine.generation) == (
        "starting", None, claimed + 2,
    )
    assert await _live_session_ids(pg_sessions) == []
    async with pg_sessions() as db:
        assert await db.scalar(select(func.count()).select_from(Session)) == 0


async def test_a_release_never_calls_fly_for_a_machine_rebound_after_its_binding_read(
    assigned, pg_seed, pg_sessions, pm, rec, monkeypatch
):
    """Gated after the binding is read. The machine is stopped, cooled, warmed
    and assigned to another session through guarded moves that do not lock
    the session being released. The release's move is guarded on the
    generation it read, so it is refused: no Fly call, the other session
    keeps its machine."""
    await pg_seed(_live("s_other", "m1"))
    gate = Gate()
    monkeypatch.setattr(
        ops, "read_machine_binding", gated(ops.read_machine_binding, after=gate)
    )

    release = asyncio.create_task(pm.release_session("s1"))
    try:
        await gate.reached()
        await _move(pg_sessions, "m1", states.STOPPING, states.ASSIGNED, session_id=None)
        await _move(pg_sessions, "m1", states.COLD, states.STOPPING)
        await _move(pg_sessions, "m1", states.HOT, states.COLD)
        await _move(
            pg_sessions, "m1", states.ASSIGNED, states.HOT, session_id="s_other"
        )
        before = await _machine(pg_sessions, "m1")
        gate.open()
        result = await asyncio.wait_for(release, DEFAULT_TIMEOUT)
    finally:
        release.cancel()

    assert (result.outcome, result.machine) == (RELEASED, None)
    assert rec.calls == []
    after = await _machine(pg_sessions, "m1")
    assert (after.pool, after.session_id, after.generation) == (
        "assigned", "s_other", before.generation,
    )
    assert (await _session(pg_sessions, "s1")).status == "released"
    assert (await _session(pg_sessions, "s_other")).status == "live"


# ===========================================================================
# Fixup 1
# ===========================================================================

INTERNAL = {"Authorization": "Bearer internal-secret"}


@pytest_asyncio.fixture
async def internal_client(pg_sessions, monkeypatch):
    """GET /internal/resolve/{id} on its own connection per request, recording
    each request's backend pid. Rolls back at the end: only what the route
    commits itself would survive."""
    pids: list[int] = []

    async def override_get_db():
        async with pg_sessions() as db:
            pids.append(await backend_pid(db))
            try:
                yield db
            finally:
                await db.rollback()

    monkeypatch.setattr(settings, "internal_api_token", "internal-secret")
    app.dependency_overrides[get_db] = override_get_db
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as http:
        http.pids = pids
        yield http
    app.dependency_overrides.clear()


# --- 1. Resolve confirms an expiry under the session lock ---


async def test_resolve_does_not_expire_a_session_extended_between_its_read_and_its_clock(
    pg_seed, pg_sessions, pm, internal_client, monkeypatch
):
    """The read finds the old expiry; an extend commits; the old expiry passes
    before resolve reads the clock. Resolve then confirms under the lock,
    sees the extension and answers 200, not the 404 the proxy would cache."""
    from app.routers import internal as internal_router

    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"),
        _live("s1", "m1", expires_in=1.5),
    )
    gate = Gate()
    monkeypatch.setattr(
        internal_router, "get_session", gated(internal_router.get_session, after=gate)
    )

    resolve = asyncio.create_task(
        internal_client.get("/internal/resolve/s1", headers=INTERNAL)
    )
    try:
        await gate.reached()
        await pm.extend_session("s1", 300)
        await asyncio.sleep(1.8)
        gate.open()
        response = await asyncio.wait_for(resolve, DEFAULT_TIMEOUT)
    finally:
        resolve.cancel()

    assert response.status_code == 200, response.text
    assert response.json() == {"machine_id": "m1", "status": "live"}


async def test_resolve_waits_for_an_extend_holding_the_session_lock(
    pg_seed, pg_sessions, rec, internal_client, monkeypatch
):
    """The extend has written its new expiry and holds the row, uncommitted;
    the committed expiry is already past. Resolve must wait for the extend,
    then answer 200."""
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"),
        _live("s1", "m1", expires_in=1.5),
    )
    gate = Gate()
    extend_pids: list[int] = []
    monkeypatch.setattr(
        ops, "create_session_extension", gated(ops.create_session_extension, after=gate)
    )
    extender = PoolManager(
        rec.svc, MagicMock(), MagicMock(),
        session_factory=recording_factory(pg_sessions, extend_pids),
    )

    extend = asyncio.create_task(extender.extend_session("s1", 300))
    resolve = None
    try:
        await gate.reached()
        await asyncio.sleep(1.8)
        resolve = asyncio.create_task(
            internal_client.get("/internal/resolve/s1", headers=INTERNAL)
        )
        await wait_until_blocked(
            pg_sessions, resolve, internal_client.pids, extend_pids[-1]
        )
        gate.open()
        await asyncio.wait_for(extend, DEFAULT_TIMEOUT)
        response = await asyncio.wait_for(resolve, DEFAULT_TIMEOUT)
    finally:
        extend.cancel()
        if resolve is not None:
            resolve.cancel()

    assert response.status_code == 200, response.text
    assert response.json() == {"machine_id": "m1", "status": "live"}


async def test_resolve_answers_503_session_busy_when_the_lock_is_held_too_long(
    pg_seed, pg_sessions, internal_client
):
    """A lock held beyond resolve's 2s bound is retryable (the proxy caches
    only final answers), never session_not_active."""
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"),
        _live("s1", "m1", expires_in=-5),
    )
    loop = asyncio.get_running_loop()

    async with holding(pg_sessions, lock_session_row("s1")):
        started = loop.time()
        response = await asyncio.wait_for(
            internal_client.get("/internal/resolve/s1", headers=INTERNAL), 8
        )
        elapsed = loop.time() - started

    assert response.status_code == 503
    assert response.json()["detail"] == {"error": "session_busy"}
    assert 1.5 <= elapsed < 3.5, elapsed
    # Once the lock is free the expiry is confirmed and final.
    again = await internal_client.get("/internal/resolve/s1", headers=INTERNAL)
    assert again.status_code == 404
    assert again.json()["detail"] == {"error": "session_not_active", "status": "expired"}


# --- 2. Pool resume is bounded ---


async def test_pool_resume_behind_a_shared_lock_answers_503_and_changes_nothing(
    pg_sessions, stop_client, monkeypatch
):
    async with pg_sessions() as db:
        await db.execute(update(PoolConfig).values(paused=True))
        await db.commit()
    monkeypatch.setattr(
        ui, "set_lock_timeout", functools.partial(ops.set_lock_timeout, timeout=SHORT)
    )

    # An allocation's shared lock on the configuration row.
    async with holding(pg_sessions, lock_config_shared_row()):
        response = await asyncio.wait_for(
            stop_client.post("/api/ui/pool/start", headers=ADMIN), 5
        )

    assert response.status_code == 503
    async with pg_sessions() as db:
        assert await db.scalar(select(PoolConfig.paused).where(PoolConfig.id == 1)) is True
    # Retryable once the allocation is done.
    retry = await stop_client.post("/api/ui/pool/start", headers=ADMIN)
    assert retry.status_code == 200
    async with pg_sessions() as db:
        assert await db.scalar(select(PoolConfig.paused).where(PoolConfig.id == 1)) is False


def lock_config_shared_row():
    return select(PoolConfig.id).where(PoolConfig.id == 1).with_for_update(read=True)


# --- 3. The replenisher reads the pause flag before each create ---


async def test_the_replenisher_sends_no_create_after_pool_stop_commits(
    pg_sessions, rec, stop_client, monkeypatch
):
    """The first creation completes. Held before the second, pool stop
    commits. The second must not be sent to Fly at all."""
    async with pg_sessions() as db:
        await db.execute(
            update(PoolConfig).values(desired_pool_size=3, warm_pool_min=0, max_burst_size=3)
        )
        await db.commit()
    gate = Gate()
    real_sleep = asyncio.sleep

    async def pause_between_creations(seconds):
        await gate.wait()
        await real_sleep(0)

    monkeypatch.setattr(
        replenisher, "asyncio", SimpleNamespace(sleep=pause_between_creations)
    )

    cycle = asyncio.create_task(replenisher.run_once(rec.svc, pg_sessions))
    try:
        await gate.reached()
        assert rec.names.count("create_machine") == 1
        assert (await _machine(pg_sessions, "m_new")).pool == "cold"
        await pool_stop(stop_client)
        gate.open()
        await asyncio.wait_for(cycle, DEFAULT_TIMEOUT)
    finally:
        cycle.cancel()

    assert rec.names.count("create_machine") == 1


# --- 4. A failed uncordon ---


@pytest.fixture
def no_backoff(monkeypatch):
    monkeypatch.setattr(machine_flows, "UNCORDON_BACKOFF_SECONDS", 0)


async def test_a_transient_uncordon_failure_succeeds_on_retry(
    pg_seed, pm, rec, no_backoff
):
    await pg_seed(make_machine("m1", pool="hot"))
    attempts = []

    async def fail_once(*args):
        attempts.append(args)
        if len(attempts) == 1:
            raise RuntimeError("Fly hiccup")

    rec.hooks["uncordon"] = fail_once

    view = await pm.create_session(ttl=600, api_key="k")

    assert view["status"] == "live"
    assert rec.names.count("uncordon") == 2
    assert rec.names.count("set_metadata") == 2


async def test_a_persistent_uncordon_failure_ends_the_session_stops_the_machine_and_answers_502(
    pg_seed, pg_sessions, api, rec, no_backoff
):
    await pg_seed(make_machine("m1", pool="hot"))

    async def always(*args):
        raise RuntimeError("Fly refuses")

    rec.hooks["uncordon"] = always

    response = await api.post("/sessions", json={"ttl": 300}, headers=KEY)

    assert response.status_code == 502
    assert "the session was ended and its machine stopped" in response.json()["detail"]
    assert rec.names.count("uncordon") == 3
    assert "set_metadata" not in rec.names
    # The machine was released through the normal flow: cordon, stop, poll.
    assert rec.names[-3:] == ["cordon", "stop_machine", "find_machine"]
    assert (await _machine(pg_sessions, "m1")).pool == "cold"
    assert await _live_session_ids(pg_sessions) == []
    async with pg_sessions() as db:
        session = (await db.scalars(select(Session))).one()
    assert (session.status, session.release_reason) == ("released", "allocation_failed")


async def test_a_takeover_between_uncordon_attempts_sends_nothing_further(
    pg_seed, pg_sessions, pm, rec, no_backoff
):
    await pg_seed(make_machine("m1", pool="hot"))
    gate = Gate()
    attempts = []

    async def fail_after_the_gate(*args):
        attempts.append(args)
        await gate.wait()
        raise RuntimeError("Fly refuses")

    rec.hooks["uncordon"] = fail_after_the_gate

    request = asyncio.create_task(pm.create_session(ttl=600, api_key="k"))
    try:
        await gate.reached()
        await _take_over(pg_sessions, "m1", states.ASSIGNED)
        gate.open()
        with pytest.raises(pool_manager.AllocationFailed):
            await asyncio.wait_for(request, DEFAULT_TIMEOUT)
    finally:
        request.cancel()

    assert rec.names == ["find_machine", "browser_ready", "uncordon"]
    assert await _live_session_ids(pg_sessions) == []
    assert (await _machine(pg_sessions, "m1")).pool == "destroy_queue"


# --- 5. The sweep of unbound live sessions ---


async def _sweep_svc():
    return fly_service([fly("m1", "started")])


async def test_the_watcher_ends_the_older_of_two_live_sessions_naming_one_machine(
    pg_seed, pg_sessions
):
    """The legacy state: the old release left a session live; a later
    allocation reused the machine and linked only the new session."""
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s_new"),
        _live("s_old", "m1"),
        _live("s_new", "m1"),
    )
    before = await _machine(pg_sessions, "m1")
    svc = await _sweep_svc()

    await dead_watcher.run_once(svc, pg_sessions)

    old = await _session(pg_sessions, "s_old")
    assert (old.status, old.release_reason) == ("lost", "unbound")
    assert (await _session(pg_sessions, "s_new")).status == "live"
    after = await _machine(pg_sessions, "m1")
    assert (after.pool, after.session_id, after.generation) == (
        before.pool, before.session_id, before.generation,
    )
    svc.stop_machine.assert_not_called()
    svc.destroy_machine.assert_not_called()
    async with pg_sessions() as db:
        events = (
            await db.execute(
                select(PoolEvent.event_type, PoolEvent.session_id, PoolEvent.details)
                .where(PoolEvent.event_type == "session_lost")
            )
        ).all()
    assert [tuple(e) for e in events] == [("session_lost", "s_old", "unbound")]


@pytest.mark.parametrize(
    "machine_row",
    [
        make_machine("m_x", pool="cold"),
        make_machine("m_x", pool="assigned", session_id=None),
        make_machine("m_x", pool="assigned", session_id="s_someone_else"),
        None,
    ],
    ids=["cold", "assigned-linked-to-nobody", "linked-to-another", "missing"],
)
async def test_a_live_session_without_an_exact_binding_is_swept(
    pg_seed, pg_sessions, machine_row
):
    rows = [_live("s_x", "m_x")]
    if machine_row is not None:
        rows.insert(0, machine_row)
    await pg_seed(*rows)

    ended = await dead_watcher.sweep_unbound_sessions(pg_sessions)

    assert ended == ["s_x"]
    session = await _session(pg_sessions, "s_x")
    assert (session.status, session.release_reason) == ("lost", "unbound")


async def test_the_sweep_leaves_a_healthy_bound_session_alone(pg_seed, pg_sessions):
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"), _live("s1", "m1")
    )

    assert await dead_watcher.sweep_unbound_sessions(pg_sessions) == []

    assert (await _session(pg_sessions, "s1")).status == "live"
    assert await _events(pg_sessions, "session_lost") == 0


async def test_a_sweep_racing_a_normal_release_skips_the_held_session_and_ends_it_once(
    pg_seed, pg_sessions, pm, rec, monkeypatch
):
    """An unbound live session is released normally; held after the release's
    UPDATE, with the session lock. The sweep (it listed the session) skips
    the held row at once instead of waiting, and the release ends it: one
    session_released, no session_lost."""
    await pg_seed(make_machine("m_x", pool="cold"), _live("s_x", "m_x"))
    gate = Gate()
    monkeypatch.setattr(
        ops, "record_pool_event", gated(ops.record_pool_event, after=gate)
    )
    releaser = PoolManager(rec.svc, MagicMock(), ProxyService(rec.svc), session_factory=pg_sessions)
    loop = asyncio.get_running_loop()

    release = asyncio.create_task(releaser.release_session("s_x"))
    try:
        await gate.reached()
        started = loop.time()
        ended = await asyncio.wait_for(dead_watcher.sweep_unbound_sessions(pg_sessions), 3)
        assert loop.time() - started < 1.5
        assert ended == []
        gate.open()
        await asyncio.wait_for(release, DEFAULT_TIMEOUT)
    finally:
        release.cancel()

    assert (await _session(pg_sessions, "s_x")).status == "released"
    assert await _events(pg_sessions, "session_released") == 1
    assert await _events(pg_sessions, "session_lost") == 0


async def test_extend_refuses_a_live_session_that_is_not_bound_to_its_machine(
    pg_seed, pg_sessions, pm, api
):
    await pg_seed(make_machine("m_x", pool="cold"), _live("s_x", "m_x"))

    with pytest.raises(ValueError, match="not attached"):
        await pm.extend_session("s_x", 300)
    response = await api.patch("/sessions/s_x/extend", json={"extend_by": 300}, headers=KEY)

    assert response.status_code == 400
    assert (await _session(pg_sessions, "s_x")).ttl == 600


# --- 6. The release has one overall limit ---


@pytest.fixture
def short_release_limit(monkeypatch):
    monkeypatch.setattr(machine_flows, "RELEASE_LIMIT_SECONDS", 3)
    monkeypatch.setattr(machine_flows, "_PHASE3_RESERVE_SECONDS", 0.5)
    monkeypatch.setattr(machine_flows, "STOP_RETRY_PAUSE_SECONDS", 0.05)
    monkeypatch.setattr(machine_flows, "STOP_RETRY_PAUSE_MAX_SECONDS", 0.2)


async def test_delete_returns_within_the_release_limit_when_fly_never_reports_stopped(
    assigned, pg_sessions, api, rec, short_release_limit
):
    rec.fly_state["m1"] = "stopping"
    loop = asyncio.get_running_loop()

    started = loop.time()
    response = await asyncio.wait_for(api.delete("/sessions/s1", headers=KEY), 8)
    elapsed = loop.time() - started

    assert response.json() == {"status": "released", "stop_confirmed": False}
    assert elapsed < 4.5, elapsed
    assert (await _machine(pg_sessions, "m1")).pool == "stopping"
    assert (await _session(pg_sessions, "s1")).status == "released"


async def test_a_stop_that_hangs_is_cut_at_the_release_limit(
    assigned, pg_sessions, api, rec, short_release_limit
):
    async def hang(*args):
        await asyncio.sleep(60)

    rec.hooks["stop_machine"] = hang
    loop = asyncio.get_running_loop()

    started = loop.time()
    response = await asyncio.wait_for(api.delete("/sessions/s1", headers=KEY), 8)
    elapsed = loop.time() - started

    assert response.json() == {"status": "released", "stop_confirmed": False}
    assert elapsed < 4.5, elapsed
    assert (await _machine(pg_sessions, "m1")).pool == "stopping"


def stop_fails(rec, machine_id: str, times: int | None):
    """Fly's stop answers an error ``times`` times (every time with None),
    then stops the machine: reads report ``started`` until then."""
    rec.fly_state[machine_id] = "started"
    failed = 0

    async def stop(*args, **kwargs):
        nonlocal failed
        if times is None or failed < times:
            failed += 1
            raise RuntimeError("Fly answered 500")
        rec.fly_state[machine_id] = "stopped"

    rec.hooks["stop_machine"] = stop


async def test_delete_retries_a_stop_that_failed_once_and_confirms_it(
    assigned, pg_sessions, api, rec, short_release_limit
):
    stop_fails(rec, "m1", times=1)

    response = await asyncio.wait_for(api.delete("/sessions/s1", headers=KEY), 8)

    assert response.json() == {"status": "released", "stop_confirmed": True}
    assert rec.names.count("stop_machine") == 2
    assert rec.names[0] == "cordon"
    # No connection held during any attempt, nor during the reads between.
    assert set(rec.checked_out()) == {0}
    assert (await _machine(pg_sessions, "m1")).pool == "cold"


async def test_delete_whose_stop_keeps_failing_answers_within_the_limit_unconfirmed(
    assigned, pg_sessions, api, rec, short_release_limit
):
    stop_fails(rec, "m1", times=None)
    loop = asyncio.get_running_loop()

    started = loop.time()
    response = await asyncio.wait_for(api.delete("/sessions/s1", headers=KEY), 8)
    elapsed = loop.time() - started

    assert response.json() == {"status": "released", "stop_confirmed": False}
    assert elapsed < 4.5, elapsed
    assert rec.names.count("stop_machine") >= 5
    assert set(rec.checked_out()) == {0}
    assert (await _machine(pg_sessions, "m1")).pool == "stopping"
    assert (await _session(pg_sessions, "s1")).status == "released"


async def test_a_failed_allocation_sends_one_stop_and_answers_quickly(
    pg_seed, pg_sessions, pm, rec, proxy_domain, short_release_limit, monkeypatch
):
    monkeypatch.setattr(machine_flows, "UNCORDON_BACKOFF_SECONDS", 0.01)
    await pg_seed(make_machine("m1", pool="hot"))
    rec.fly_state["m1"] = "started"

    async def fail(*args, **kwargs):
        raise RuntimeError("Fly answered 500")

    rec.hooks["uncordon"] = fail
    rec.hooks["stop_machine"] = fail
    loop = asyncio.get_running_loop()
    started = loop.time()

    with pytest.raises(pool_manager.AllocationFailed, match="stopping"):
        await asyncio.wait_for(pm.create_session(ttl=300), 8)

    assert loop.time() - started < 1.5
    assert rec.names.count("stop_machine") == 1
    assert (await _machine(pg_sessions, "m1")).pool == "stopping"


async def test_a_takeover_between_stop_attempts_ends_the_retries(
    assigned, pg_sessions, api, rec, short_release_limit
):
    """The row is taken over (as by the dead watcher) after the first stop
    failed: the next attempt's re-check reads it and sends nothing more."""
    rec.fly_state["m1"] = "started"

    async def fail_after_a_takeover(*args, **kwargs):
        await _take_over(pg_sessions, "m1", states.STOPPING)
        raise RuntimeError("Fly answered 500")

    rec.hooks["stop_machine"] = fail_after_a_takeover

    response = await asyncio.wait_for(api.delete("/sessions/s1", headers=KEY), 8)

    assert response.json() == {"status": "released", "stop_confirmed": False}
    assert rec.names.count("stop_machine") == 1
    assert (await _machine(pg_sessions, "m1")).pool == states.DESTROY_QUEUE


async def test_a_cold_start_phase_three_timeout_says_what_is_true(
    pg_seed, pg_sessions, pm, rec, short_lock_wait
):
    await pg_seed(make_machine("m1", pool="cold"))
    holder = pg_sessions()
    await holder.__aenter__()

    async def lock_after_the_start(*args, **kwargs):
        await holder.execute(lock_config_row())

    rec.hooks["wait_for_state"] = lock_after_the_start
    try:
        with pytest.raises(LockBusy) as busy:
            await asyncio.wait_for(pm.create_session(ttl=600, api_key="k"), 5)
    finally:
        await holder.rollback()
        await holder.__aexit__(None, None, None)

    message = str(busy.value)
    assert "nothing was changed" not in message
    assert "no session was created" in message and "dead watcher" in message


async def test_an_admin_start_phase_three_timeout_says_what_is_true(
    pg_seed, pg_sessions, pm, rec, short_lock_wait
):
    await pg_seed(make_machine("c1", pool="cold"))
    holder = pg_sessions()
    await holder.__aenter__()

    async def lock_after_the_start(*args, **kwargs):
        await holder.execute(lock_config_row())

    rec.hooks["wait_for_state"] = lock_after_the_start
    try:
        with pytest.raises(LockBusy) as busy:
            await asyncio.wait_for(pm.admin_start_machine("c1"), 5)
    finally:
        await holder.rollback()
        await holder.__aexit__(None, None, None)

    assert "nothing was changed" not in str(busy.value)
    assert "left starting" in str(busy.value)
    assert (await _machine(pg_sessions, "c1")).pool == "starting"


# --- 7. A missing configuration row fails closed ---


async def test_an_allocation_fails_closed_when_the_configuration_row_is_missing(
    pg_seed, pg_sessions, pm, rec
):
    await pg_seed(make_machine("m1", pool="hot"))
    async with pg_sessions() as db:
        await db.execute(PoolConfig.__table__.delete())
        await db.commit()

    with pytest.raises(RuntimeError, match="pool_config"):
        await pm.create_session(ttl=600, api_key="k")

    assert (await _machine(pg_sessions, "m1")).pool == "hot"
    assert await _live_session_ids(pg_sessions) == []
    assert rec.calls == []


async def test_the_replenisher_creates_nothing_when_the_configuration_row_is_missing(
    pg_sessions, rec, caplog
):
    """Two cycles: the pause check requires the row, so no Fly create goes
    out (it would be an orphan: registration fails closed too), an error is
    logged, and no machine row exists."""
    async with pg_sessions() as db:
        await db.execute(PoolConfig.__table__.delete())
        await db.commit()

    with pytest.raises(RuntimeError, match="pool_config"):
        await replenisher.create_machine(pg_sessions, rec.svc, "iad", "img:1")
    caplog.set_level(logging.ERROR)
    await replenisher.run_once(rec.svc, pg_sessions)
    await replenisher.run_once(rec.svc, pg_sessions)

    assert rec.calls == []
    async with pg_sessions() as db:
        assert await db.scalar(select(func.count()).select_from(Machine)) == 0


# ===========================================================================
# Fixup 2
# ===========================================================================


async def _always_fail(*args, **kwargs):
    raise RuntimeError("Fly refuses")


@pytest.fixture
def quick_cleanup(monkeypatch):
    """A short pause between clean-up attempts and a short lock wait for the
    pool manager's own transactions (not phase 3 of a stop, which passes the
    time it has left)."""
    monkeypatch.setattr(pool_manager, "CLEANUP_PAUSE_SECONDS", 0.3)
    monkeypatch.setattr(
        ops, "set_lock_timeout", functools.partial(ops.set_lock_timeout, timeout=SHORT)
    )


async def _hold_session_from_the_first_uncordon(pg_sessions, rec, holder, release_after=None):
    """The first uncordon attempt takes the session row FOR UPDATE on
    ``holder`` (another connection) and, if ``release_after`` is given, lets
    go of it that many seconds later; every attempt then fails."""
    first = []

    async def hook(*args, **kwargs):
        if not first:
            first.append(1)
            (session_id,) = await _live_session_ids(pg_sessions)
            await holder.execute(lock_session_row(session_id))
            if release_after is not None:

                async def let_go():
                    await asyncio.sleep(release_after)
                    await holder.rollback()

                first.append(asyncio.create_task(let_go()))
        raise RuntimeError("Fly refuses")

    rec.hooks["uncordon"] = hook
    return first


# --- 1. A failed allocation's clean-up ---


async def test_a_failed_allocation_whose_session_cannot_be_ended_says_so(
    pg_seed, pg_sessions, api, rec, no_backoff, quick_cleanup, caplog
):
    await pg_seed(make_machine("m1", pool="hot"))
    caplog.set_level(logging.ERROR)
    holder = pg_sessions()
    await holder.__aenter__()
    try:
        await _hold_session_from_the_first_uncordon(pg_sessions, rec, holder)
        response = await asyncio.wait_for(
            api.post("/sessions", json={"ttl": 300}, headers=KEY), 15
        )
    finally:
        await holder.rollback()
        await holder.__aexit__(None, None, None)

    assert response.status_code == 502
    detail = response.json()["detail"]
    assert "could not be ended" in detail and "expires at" in detail
    assert "was ended" not in detail
    # Still live and bound: it holds the machine until its TTL.
    (session_id,) = await _live_session_ids(pg_sessions)
    assert (await _machine(pg_sessions, "m1")).pool == "assigned"
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert any(session_id in e and "m1" in e for e in errors), errors


async def test_a_failed_allocations_cleanup_is_retried_when_the_row_is_freed_between_attempts(
    pg_seed, pg_sessions, pm, rec, no_backoff, quick_cleanup
):
    await pg_seed(make_machine("m1", pool="hot"))
    holder = pg_sessions()
    await holder.__aenter__()
    try:
        first = await _hold_session_from_the_first_uncordon(
            pg_sessions, rec, holder, release_after=0.45
        )
        with pytest.raises(pool_manager.AllocationFailed) as failed:
            await asyncio.wait_for(pm.create_session(ttl=600, api_key="k"), 15)
        await first[1]
    finally:
        await holder.__aexit__(None, None, None)

    assert "the session was ended and its machine stopped" in str(failed.value), str(failed.value)
    async with pg_sessions() as db:
        session = (await db.scalars(select(Session))).one()
    assert (session.status, session.release_reason) == ("released", "allocation_failed")
    assert rec.names[-3:] == ["cordon", "stop_machine", "find_machine"]
    assert (await _machine(pg_sessions, "m1")).pool == "cold"


async def test_a_database_error_in_the_cleanup_is_not_retried_and_is_reported_honestly(
    pg_seed, pg_sessions, pm, rec, no_backoff, quick_cleanup, caplog, monkeypatch
):
    await pg_seed(make_machine("m1", pool="hot"))
    rec.hooks["uncordon"] = _always_fail
    attempts = []

    async def broken(*args, **kwargs):
        attempts.append(1)
        raise RuntimeError("database went away")

    monkeypatch.setattr(ops, "lock_session", broken)
    caplog.set_level(logging.ERROR)

    with pytest.raises(pool_manager.AllocationFailed) as failed:
        await pm.create_session(ttl=600, api_key="k")

    assert len(attempts) == 1
    assert "could not be ended" in str(failed.value)
    assert "was ended" not in str(failed.value)
    assert len(await _live_session_ids(pg_sessions)) == 1
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert any("database went away" in e for e in errors), errors


# --- 2. Release phase 3 runs under the limit ---


async def test_a_slow_phase_three_is_cut_off_at_the_release_limit(
    assigned, pg_engine, pg_sessions, pm, rec, monkeypatch
):
    monkeypatch.setattr(machine_flows, "RELEASE_LIMIT_SECONDS", 0.7)
    monkeypatch.setattr(machine_flows, "_PHASE3_RESERVE_SECONDS", 0.3)
    real = machine_flows.transition_machine

    async def slow(db, *args, **kwargs):
        await db.execute(text("select pg_sleep(1.1)"))
        return await real(db, *args, **kwargs)

    monkeypatch.setattr(machine_flows, "transition_machine", slow)
    loop = asyncio.get_running_loop()

    started = loop.time()
    result = await asyncio.wait_for(pm.release_session("s1"), 5)
    elapsed = loop.time() - started

    assert result.outcome == RELEASED
    # Cut off mid-phase-3: whether it committed is not known.
    assert result.machine == machine_flows.UNCONFIRMED
    assert elapsed < 1.05, elapsed
    assert (await _machine(pg_sessions, "m1")).pool in ("cold", "stopping")
    assert (await _session(pg_sessions, "s1")).status == "released"
    await asyncio.sleep(0.3)
    assert pg_engine.pool.checkedout() == 0
    async with pg_sessions() as db:
        idle = await db.scalar(
            text(
                "select count(*) from pg_stat_activity where datname = current_database() "
                "and state like 'idle in transaction%' and pid <> pg_backend_pid()"
            )
        )
    assert idle == 0


# --- 3. A takeover seen during registration ---


async def test_a_replacement_session_keeps_its_machine_when_the_first_request_is_taken_over(
    pg_seed, pg_sessions, pm, rec
):
    """The reviewer's schedule: the uncordon is in flight; the session is
    released and a new request takes the same machine. The first request
    answers 502 and sends nothing further to the replacement's machine."""
    await pg_seed(make_machine("m1", pool="hot"))
    gate = Gate()
    calls = []

    async def gate_the_first(*args):
        calls.append(args)
        if len(calls) == 1:
            await gate.wait()

    rec.hooks["uncordon"] = gate_the_first

    first = asyncio.create_task(pm.create_session(ttl=600, api_key="k"))
    try:
        await gate.reached()
        (first_id,) = await _live_session_ids(pg_sessions)
        await pm.release_session(first_id)
        second = await pm.create_session(ttl=600, api_key="k")
        gate.open()
        with pytest.raises(pool_manager.AllocationFailed) as failed:
            await asyncio.wait_for(first, DEFAULT_TIMEOUT)
    finally:
        first.cancel()

    assert second["id"] != first_id and second["machine_id"] == "m1"
    # Cleaned up honestly: the first session had already been ended.
    assert "taken over" in str(failed.value) and "already been ended" in str(failed.value)
    # Metadata was written only for the replacement session.
    written = [c[1] for c in rec.calls if c[0] == "set_metadata" and c[1][1] == "session_id"]
    assert [w[2] for w in written] == [second["id"]]
    machine = await _machine(pg_sessions, "m1")
    assert (machine.pool, machine.session_id) == ("assigned", second["id"])
    assert await _live_session_ids(pg_sessions) == [second["id"]]


async def test_a_takeover_during_the_last_metadata_write_fails_the_allocation(
    pg_seed, pg_sessions, pm, rec
):
    await pg_seed(make_machine("m1", pool="hot"))
    gate = Gate()
    writes = []

    async def gate_the_last(*args):
        writes.append(args)
        if len(writes) == 2:
            await gate.wait()

    rec.hooks["set_metadata"] = gate_the_last

    request = asyncio.create_task(pm.create_session(ttl=600, api_key="k"))
    try:
        await gate.reached()
        await _take_over(pg_sessions, "m1", states.ASSIGNED)
        gate.open()
        with pytest.raises(pool_manager.AllocationFailed) as failed:
            await asyncio.wait_for(request, DEFAULT_TIMEOUT)
    finally:
        request.cancel()

    assert "taken over" in str(failed.value)
    # The clean-up ended the session; the machine had already moved on.
    assert "the session was ended; its machine had already moved on" in str(failed.value)
    assert await _live_session_ids(pg_sessions) == []
    assert (await _machine(pg_sessions, "m1")).pool == "destroy_queue"


# --- 5. The sweep skips rows another transaction holds ---


async def test_a_held_candidate_does_not_delay_the_rest_of_the_watcher_pass(
    pg_seed, pg_sessions
):
    await pg_seed(
        make_machine("m_a", pool="cold"),
        make_machine("m_b", pool="cold"),
        _live("s_a", "m_a"),
        _live("s_b", "m_b"),
    )
    svc = fly_service([fly("m_a", "stopped"), fly("m_b", "stopped")])
    loop = asyncio.get_running_loop()

    async with holding(pg_sessions, lock_session_row("s_a")):
        started = loop.time()
        await asyncio.wait_for(dead_watcher.run_once(svc, pg_sessions), 10)
        elapsed = loop.time() - started

        # Far under the 5s lock timeout: it did not wait.
        assert elapsed < 1.5, elapsed
        assert (await _session(pg_sessions, "s_b")).release_reason == "unbound"
        assert (await _session(pg_sessions, "s_a")).status == "live"
        svc.list_machines.assert_awaited()

    await dead_watcher.run_once(svc, pg_sessions)

    ended = await _session(pg_sessions, "s_a")
    assert (ended.status, ended.release_reason) == ("lost", "unbound")


# ===========================================================================
# Fixup 3: an unreadable assignment is unconfirmed, not lost
# ===========================================================================


def _warnings(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]


async def _assert_handed_out(pg_sessions, rec, session_id) -> None:
    """The session is live, its machine is assigned to it, and nothing was
    done to stop it."""
    assert (await _session(pg_sessions, session_id)).status == "live"
    machine = await _machine(pg_sessions, "m1")
    assert (machine.pool, machine.session_id) == ("assigned", session_id)
    assert "cordon" not in rec.names and "stop_machine" not in rec.names


@pytest.fixture
def quick_claim_read(monkeypatch):
    monkeypatch.setattr(phases, "CLAIM_READ_DB_TIMEOUT", "300ms")
    monkeypatch.setattr(phases, "CLAIM_READ_SECONDS", 0.6)


async def test_a_final_check_behind_a_table_lock_is_bounded_and_hands_the_session_out(
    pg_seed, pg_sessions, api, rec, quick_claim_read, caplog
):
    """A migration's ACCESS EXCLUSIVE on machines, taken after the allocation
    committed and during the last metadata write: the final read must give up
    within its bound while the lock is still held, and the session is handed
    out."""
    await pg_seed(make_machine("m1", pool="hot"))
    caplog.set_level(logging.WARNING)
    holder = pg_sessions()
    await holder.__aenter__()
    writes = []

    async def lock_the_table_during_the_last_write(*args):
        writes.append(args)
        if len(writes) == 2:
            await holder.execute(text("LOCK TABLE machines IN ACCESS EXCLUSIVE MODE"))

    rec.hooks["set_metadata"] = lock_the_table_during_the_last_write
    loop = asyncio.get_running_loop()
    try:
        started = loop.time()
        response = await asyncio.wait_for(
            api.post("/sessions", json={"ttl": 300}, headers=KEY), 6
        )
        elapsed = loop.time() - started
        # Answered while the lock was still held.
        assert len(writes) == 2
        assert elapsed < 3, elapsed
    finally:
        await holder.rollback()
        await holder.__aexit__(None, None, None)

    assert response.status_code == 200, response.text
    assert any("Could not confirm machine m1" in w for w in _warnings(caplog))
    await _assert_handed_out(pg_sessions, rec, response.json()["id"])


async def test_a_cancelled_statement_in_the_final_check_is_retried(
    pg_seed, pg_sessions, pm, rec, monkeypatch, caplog
):
    await pg_seed(make_machine("m1", pool="hot"))
    caplog.set_level(logging.WARNING)
    monkeypatch.setattr(phases, "CLAIM_READ_DB_TIMEOUT", "200ms")
    real = phases.read_machine_state
    reads = []

    async def first_one_is_cancelled(db, machine_id):
        reads.append(1)
        if len(reads) == 1:
            # A real statement the database cancels (statement_timeout).
            await db.execute(text("select pg_sleep(1)"))
        return await real(db, machine_id)

    monkeypatch.setattr(phases, "read_machine_state", first_one_is_cancelled)

    view = await asyncio.wait_for(pm.create_session(ttl=600, api_key="k"), 6)

    assert len(reads) == 2
    assert any(
        "attempt 1 of 2" in w and "statement timeout" in w for w in _warnings(caplog)
    ), _warnings(caplog)
    # The retry read it: nothing was left unconfirmed.
    assert not any("Could not confirm" in w for w in _warnings(caplog))
    await _assert_handed_out(pg_sessions, rec, view["id"])


async def test_a_final_check_that_fails_twice_hands_the_session_out_untouched(
    pg_seed, pg_sessions, pm, rec, monkeypatch, caplog
):
    await pg_seed(make_machine("m1", pool="hot"))
    caplog.set_level(logging.WARNING)
    reads = []

    async def unreadable(db, machine_id):
        reads.append(1)
        raise RuntimeError("connection reset")

    monkeypatch.setattr(phases, "read_machine_state", unreadable)

    view = await pm.create_session(ttl=600, api_key="k")

    assert len(reads) == 2
    assert any("Could not confirm machine m1" in w for w in _warnings(caplog))
    assert rec.names == ["find_machine", "browser_ready", "uncordon", "set_metadata", "set_metadata"]
    await _assert_handed_out(pg_sessions, rec, view["id"])


async def test_the_claim_read_is_bounded_in_the_database(pg_seed, pg_sessions, monkeypatch):
    await pg_seed(make_machine("m1", pool="hot"))
    real = phases.read_machine_state
    seen = []

    async def look(db, machine_id):
        for name in ("statement_timeout", "lock_timeout"):
            seen.append(await db.scalar(text(f"show {name}")))
        return await real(db, machine_id)

    monkeypatch.setattr(phases, "read_machine_state", look)

    status = await phases.claim_status(pg_sessions, phases.Claim("m1", "hot", 0))

    assert status == phases.HOLDS
    assert seen == ["2s", "2s"]


# --- A clean-up cut off in phase 3 does not claim the machine is stopping ---


@pytest.mark.parametrize("committed", [True, False], ids=["commit-landed", "not-committed"])
async def test_a_failed_allocation_whose_phase_three_is_cut_off_says_it_is_unconfirmed(
    pg_seed, pg_sessions, api, rec, no_backoff, monkeypatch, committed
):
    await pg_seed(make_machine("m1", pool="hot"))
    rec.hooks["uncordon"] = _always_fail
    monkeypatch.setattr(machine_flows, "RELEASE_LIMIT_SECONDS", 0.7)
    monkeypatch.setattr(machine_flows, "_PHASE3_RESERVE_SECONDS", 0.3)
    if committed:
        real_mark = machine_flows._mark_cold

        async def slow_after_the_commit(*args):
            outcome = await real_mark(*args)
            await asyncio.sleep(2)
            return outcome

        monkeypatch.setattr(machine_flows, "_mark_cold", slow_after_the_commit)
    else:
        real_transition = machine_flows.transition_machine

        async def slow_before_the_commit(db, *args, **kwargs):
            result = await real_transition(db, *args, **kwargs)
            await db.execute(text("select pg_sleep(1.1)"))
            return result

        monkeypatch.setattr(machine_flows, "transition_machine", slow_before_the_commit)

    response = await asyncio.wait_for(
        api.post("/sessions", json={"ttl": 300}, headers=KEY), 6
    )

    assert response.status_code == 502
    detail = response.json()["detail"]
    assert "the session was ended; its machine was stopped" in detail
    assert "could not be confirmed" in detail
    assert "is stopping" not in detail
    assert (await _machine(pg_sessions, "m1")).pool == ("cold" if committed else "stopping")
    assert await _live_session_ids(pg_sessions) == []
