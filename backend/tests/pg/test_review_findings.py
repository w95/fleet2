"""The review findings of ticket 04 against real Postgres: claims taken over
before a Fly call, a registration racing with adoption, lock order and
bounded lock waits."""

import asyncio
import functools
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError

from app.config import settings
from app.db import operations as ops
from app.db import states
from app.db.engine import get_db
from app.db.models import Machine, MachineStateTransition, PoolConfig, PoolEvent, Session
from app.main import app
from app.routers import ui
from app.services.machine_service import MachineService
from app.workers import dead_watcher, destroy_processor, phases, replenisher
from app.workers.dead_watcher import (
    STOP,
    MachineSnapshot,
    Repair,
    adopt_if_confirmed,
    apply_repair,
    run_once,
)
from app.workers.destroy_processor import process_one
from tests.pg.helpers import (
    DEFAULT_TIMEOUT,
    Gate,
    backend_pid,
    gated,
    make_machine,
    wait_until_blocked,
)
from tests.worker_support import fly, fly_service
from tests.leader_support import AlwaysLeads

ADMIN = {"Authorization": "Bearer admin-secret"}
SHORT = "300ms"


async def _machine(pg_sessions, machine_id: str) -> Machine:
    async with pg_sessions() as db:
        return await db.get(Machine, machine_id)


async def _session(pg_sessions, session_id: str) -> Session:
    async with pg_sessions() as db:
        return await db.get(Session, session_id)


async def _log(pg_sessions, machine_id: str) -> list[tuple]:
    t = MachineStateTransition
    async with pg_sessions() as db:
        rows = await db.execute(
            select(t.from_state, t.to_state, t.reason)
            .where(t.machine_id == machine_id)
            .order_by(t.id)
        )
        return [tuple(r) for r in rows]


async def _events(pg_sessions) -> list[tuple]:
    async with pg_sessions() as db:
        rows = await db.execute(
            select(PoolEvent.event_type, PoolEvent.machine_id).order_by(PoolEvent.id)
        )
        return [tuple(r) for r in rows]


def _short_lock_timeout(monkeypatch, module) -> None:
    monkeypatch.setattr(
        module,
        "set_lock_timeout",
        functools.partial(ops.set_lock_timeout, timeout=SHORT),
    )


def _recording(pg_sessions, pids: list[int]):
    @asynccontextmanager
    async def factory():
        async with pg_sessions() as db:
            pids.append(await backend_pid(db))
            yield db

    return factory


async def _lock(db, model, row_id) -> None:
    await db.execute(select(model.id).where(model.id == row_id).with_for_update())


async def _assert_unlocked(pg_sessions, model, row_id) -> None:
    """Raises if another transaction holds the row."""
    async with pg_sessions() as db:
        await db.execute(
            select(model.id).where(model.id == row_id).with_for_update(nowait=True)
        )
        await db.rollback()


def _live_session(session_id: str, machine_id: str) -> Session:
    now = datetime.utcnow()
    return Session(
        id=session_id,
        machine_id=machine_id,
        status="live",
        ttl=600,
        started_at=now,
        expires_at=now + timedelta(seconds=600),
    )


@pytest_asyncio.fixture
async def api(pg_sessions, monkeypatch):
    """The pool routes with the application's own kind of get_db, each
    request on its own connection."""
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

    monkeypatch.setattr(settings, "admin_token", "admin-secret")
    monkeypatch.setattr(ui, "_machine_svc", MagicMock(spec=[]))
    app.dependency_overrides[get_db] = override_get_db
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as http:
        yield SimpleNamespace(
            stop=lambda: http.post("/api/ui/pool/stop", headers=ADMIN), pids=pids
        )
    app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# A claim taken over between its commit and the Fly call
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("by", ["pool-stop-and-processor", "allocation"])
async def test_a_stop_is_not_sent_for_a_claim_someone_took_over(
    pg_seed, pg_sessions, api, monkeypatch, by
):
    await pg_seed(make_machine("m1", pool="cold"))
    gate = Gate()
    real = phases.claim_time_left

    async def held_before_the_stop(factory, machine_id, state, generation):
        if state == states.STOPPING:  # the watcher; not the processor
            await gate.wait()
        return await real(factory, machine_id, state, generation)

    monkeypatch.setattr(phases, "claim_time_left", held_before_the_stop)
    watcher_svc = fly_service([fly("m1", "started")])
    watcher = asyncio.create_task(run_once(watcher_svc, pg_sessions))
    try:
        await gate.reached()
        if by == "pool-stop-and-processor":
            assert (await api.stop()).status_code == 200
            processor_svc = fly_service()
            assert await process_one(processor_svc, pg_sessions) == "m1"
            processor_svc.destroy_machine.assert_awaited_once_with("m1")
            expected = "destroyed"
        else:
            async with pg_sessions() as db:
                await ops.transition_machine(db, "m1", states.COLD, {states.STOPPING})
                assert (await ops.claim_cold_machine(db)).machine.id == "m1"
                await db.commit()
            expected = "starting"
        gate.open()
        await asyncio.wait_for(watcher, DEFAULT_TIMEOUT)
    finally:
        watcher.cancel()

    watcher_svc.stop_machine.assert_not_called()
    assert (await _machine(pg_sessions, "m1")).pool == expected


async def test_the_fresh_read_holds_no_connection(pg_engine, pg_seed, pg_sessions):
    await pg_seed(make_machine("m1"))
    checked_out = []
    svc = fly_service([])

    async def find(machine_id):
        checked_out.append(pg_engine.pool.checkedout())

    svc.find_machine = AsyncMock(side_effect=find)

    await run_once(svc, pg_sessions)

    assert checked_out == [0]


# ---------------------------------------------------------------------------
# Registration racing with adoption
# ---------------------------------------------------------------------------


async def _adopt(factory, machine_id: str) -> str | None:
    entry = fly(machine_id, "started")
    return await adopt_if_confirmed(
        factory, fly_service([entry]), entry, set(), datetime.now(timezone.utc)
    )


@pytest.mark.parametrize("outcome", ["commits", "outlasts-the-lock-timeout"])
async def test_adoption_during_an_uncommitted_registration(
    pg_sessions, monkeypatch, caplog, outcome
):
    if outcome == "outlasts-the-lock-timeout":
        _short_lock_timeout(monkeypatch, dead_watcher)
    caplog.set_level(logging.WARNING)
    pids: list[int] = []

    async with pg_sessions() as registration:
        holder_pid = await backend_pid(registration)
        await ops.create_machine_record(registration, "m1", "a", "iad", "s", "i")
        adoption = asyncio.create_task(
            _adopt(_recording(pg_sessions, pids), "m1")
        )
        try:
            await wait_until_blocked(pg_sessions, adoption, pids, holder_pid)
            if outcome == "commits":
                await registration.commit()
            done = await asyncio.wait_for(adoption, DEFAULT_TIMEOUT)
        finally:
            adoption.cancel()
        await registration.commit()

    assert done is None
    assert (await _machine(pg_sessions, "m1")).pool == "cold"
    assert await _log(pg_sessions, "m1") == []
    assert await _events(pg_sessions) == []
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []
    if outcome == "outlasts-the-lock-timeout":
        assert "lock wait ran out" in caplog.text


class _BreakLoop(BaseException):
    pass


async def test_a_registration_that_loses_to_adoption_skips_the_machine(
    pg_sessions, monkeypatch
):
    async with pg_sessions() as db:
        await db.execute(
            update(PoolConfig).values(
                desired_pool_size=3, warm_pool_min=0, max_burst_size=3
            )
        )
        await db.commit()
    created: list[str] = []

    async def create(**kwargs):
        machine_id = f"m{len(created) + 1}"
        created.append(machine_id)
        if machine_id == "m1":
            # The watcher gets there before the registration.
            assert await _adopt(pg_sessions, machine_id) == "adopted"
        return {"id": machine_id, "private_ip": "fdaa::1", "config": {}}

    async def sleep(seconds):
        if seconds >= 10:
            raise _BreakLoop

    svc = MagicMock()
    svc.create_machine = AsyncMock(side_effect=create)
    svc.stop_machine = AsyncMock()
    svc.update_machine = AsyncMock()
    svc.wait_for_state = AsyncMock(return_value=True)
    svc.find_machine = AsyncMock(
        side_effect=lambda machine_id: {"id": machine_id, "state": "stopped"}
    )
    monkeypatch.setattr(settings, "browser_proxy_domain", "proxy.test")
    monkeypatch.setattr(replenisher, "asyncio", SimpleNamespace(sleep=sleep))

    with pytest.raises(_BreakLoop):
        await replenisher.replenisher_loop(svc, pg_sessions, leadership=AlwaysLeads())

    assert created == ["m1", "m2", "m3"]
    assert [c.args[0] for c in svc.stop_machine.await_args_list] == ["m2", "m3"]
    assert [c.args[0] for c in svc.update_machine.await_args_list] == ["m2", "m3"]
    adopted = await _machine(pg_sessions, "m1")
    assert (adopted.pool, adopted.generation) == ("destroy_queue", 0)
    assert await _log(pg_sessions, "m1") == [
        ("orphan", "destroy_queue", "orphan_adopted")
    ]
    for machine_id in ("m2", "m3"):
        assert (await _machine(pg_sessions, machine_id)).pool == "cold"
    assert await _events(pg_sessions) == [
        ("orphan_adopted", "m1"),
        ("machine_created", "m2"),
        ("machine_created", "m3"),
    ]


# ---------------------------------------------------------------------------
# Lock order
# ---------------------------------------------------------------------------


async def test_the_processor_locks_the_session_before_the_machine(
    pg_seed, pg_sessions
):
    await pg_seed(
        make_machine("m1", pool="destroy_queue", session_id="s1"),
        _live_session("s1", "m1"),
    )
    pids: list[int] = []

    async with pg_sessions() as holder:
        holder_pid = await backend_pid(holder)
        await _lock(holder, Session, "s1")
        processing = asyncio.create_task(
            process_one(fly_service(), _recording(pg_sessions, pids))
        )
        try:
            await wait_until_blocked(pg_sessions, processing, pids, holder_pid)
            await _assert_unlocked(pg_sessions, Machine, "m1")
            await holder.commit()
            await asyncio.wait_for(processing, DEFAULT_TIMEOUT)
        finally:
            processing.cancel()

    assert (await _machine(pg_sessions, "m1")).pool == "destroyed"
    assert (await _session(pg_sessions, "s1")).status == "lost"


async def test_pool_stop_locks_no_machine_until_it_has_every_session(
    pg_seed, pg_sessions, api
):
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"),
        make_machine("m2", pool="assigned", session_id="s2"),
        _live_session("s1", "m1"),
        _live_session("s2", "m2"),
    )

    async with pg_sessions() as holder:
        holder_pid = await backend_pid(holder)
        await _lock(holder, Session, "s2")
        stop = asyncio.create_task(api.stop())
        try:
            await wait_until_blocked(pg_sessions, stop, api.pids, holder_pid)
            # s1 is pool stop's by now; m1 must not be.
            for machine_id in ("m1", "m2"):
                await _assert_unlocked(pg_sessions, Machine, machine_id)
            with pytest.raises(DBAPIError):
                await _assert_unlocked(pg_sessions, Session, "s1")
            await holder.commit()
            response = await asyncio.wait_for(stop, DEFAULT_TIMEOUT)
        finally:
            stop.cancel()

    assert response.json() == {
        "status": "paused",
        "sessions_ended": 2,
        "machines_queued": 2,
    }


# ---------------------------------------------------------------------------
# Bounded lock waits
# ---------------------------------------------------------------------------


async def _everything_stored(pg_sessions) -> list:
    async with pg_sessions() as db:
        out = []
        for model in (PoolConfig, Session, Machine, PoolEvent, MachineStateTransition):
            table = model.__table__
            out.append((await db.execute(select(table).order_by(table.c.id))).all())
        return out


@pytest.mark.parametrize(
    "model, row_id",
    [(Machine, "m2"), (Session, "s2"), (PoolConfig, 1)],
    ids=["machine", "session", "pool-config"],
)
async def test_pool_stop_behind_a_held_lock_answers_503_and_changes_nothing(
    pg_seed, pg_sessions, api, monkeypatch, model, row_id
):
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"),
        make_machine("m2", pool="assigned", session_id="s2"),
        _live_session("s1", "m1"),
        _live_session("s2", "m2"),
    )
    _short_lock_timeout(monkeypatch, ui)
    before = await _everything_stored(pg_sessions)

    async with pg_sessions() as holder:
        await _lock(holder, model, row_id)
        response = await asyncio.wait_for(api.stop(), DEFAULT_TIMEOUT)
        await holder.rollback()

    assert response.status_code == 503, response.text
    assert "nothing was changed" in response.json()["detail"]
    assert await _everything_stored(pg_sessions) == before

    # The retry the answer asks for.
    assert (await api.stop()).status_code == 200


@pytest.mark.parametrize("model, row_id", [(Machine, "m1"), (Session, "s1")])
async def test_a_watcher_repair_behind_a_held_lock_is_skipped(
    pg_seed, pg_sessions, monkeypatch, caplog, model, row_id
):
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"),
        _live_session("s1", "m1"),
        make_machine("m2"),
    )
    _short_lock_timeout(monkeypatch, dead_watcher)
    caplog.set_level(logging.WARNING)
    listed = [fly("m1", "stopped"), fly("m2", "stopped")]

    async with pg_sessions() as holder:
        await _lock(holder, model, row_id)
        await asyncio.wait_for(
            run_once(fly_service(listed), pg_sessions), DEFAULT_TIMEOUT
        )
        direct = await asyncio.wait_for(
            apply_repair(
                pg_sessions,
                fly_service(),
                MachineSnapshot("m1", "assigned", 0, None, "s1"),
                Repair(STOP, "retry_stop"),
            ),
            DEFAULT_TIMEOUT,
        )
        await holder.rollback()

    assert direct is False
    assert (await _machine(pg_sessions, "m1")).pool == "assigned"
    assert (await _session(pg_sessions, "s1")).status == "live"
    assert (await _machine(pg_sessions, "m2")).pool == "cold"
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []
    assert "lock wait ran out" in caplog.text


@pytest.mark.parametrize("model, row_id", [(Machine, "m1"), (Session, "s1")])
async def test_a_finalise_behind_a_held_lock_leaves_the_row_destroying(
    pg_seed, pg_sessions, monkeypatch, caplog, model, row_id
):
    await pg_seed(
        make_machine("m1", pool="destroy_queue", session_id="s1"),
        _live_session("s1", "m1"),
    )
    _short_lock_timeout(monkeypatch, destroy_processor)
    caplog.set_level(logging.WARNING)

    async with pg_sessions() as holder:

        async def lock_during_the_delete(machine_id):
            await _lock(holder, model, row_id)

        svc = fly_service()
        svc.destroy_machine = AsyncMock(side_effect=lock_during_the_delete)
        done = await asyncio.wait_for(process_one(svc, pg_sessions), DEFAULT_TIMEOUT)
        await holder.rollback()

    assert done == "m1"
    assert (await _machine(pg_sessions, "m1")).pool == "destroying"
    assert (await _session(pg_sessions, "s1")).status == "live"
    assert await _events(pg_sessions) == []
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []


async def test_the_lock_timeout_lasts_one_transaction(pg_sessions):
    async with pg_sessions() as db:
        default = await db.scalar(text("SHOW lock_timeout"))
        await ops.set_lock_timeout(db)
        assert await db.scalar(text("SHOW lock_timeout")) == "5s"
        await db.commit()
        assert await db.scalar(text("SHOW lock_timeout")) == default


async def test_is_lock_timeout_recognises_the_real_error(pg_seed, pg_sessions):
    await pg_seed(make_machine("m1"))

    async with pg_sessions() as holder:
        await _lock(holder, Machine, "m1")
        async with pg_sessions() as db:
            await ops.set_lock_timeout(db, SHORT)
            with pytest.raises(DBAPIError) as waited:
                await asyncio.wait_for(_lock(db, Machine, "m1"), DEFAULT_TIMEOUT)

    assert ops.is_lock_timeout(waited.value)
    with pytest.raises(IntegrityError) as duplicate:
        await pg_seed(make_machine("m1"))
    assert not ops.is_lock_timeout(duplicate.value)


# ---------------------------------------------------------------------------
# An answer that says nothing, through the real MachineService
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "body",
    [b"null", b"{}", b"", b'{"id": "other", "state": "started"}'],
    ids=["null", "empty-object", "empty-body", "other-machine"],
)
async def test_an_unusable_answer_never_starts_the_destructive_chain(
    pg_seed, pg_sessions, body
):
    """Pass 1: an empty list and a 200 that is not the machine. Pass 2: a
    healthy list and read. The machine is never written off, so never revived
    and never deleted."""
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1"),
        _live_session("s1", "m1"),
    )
    entry = fly("m1", "started")
    healthy = False
    requests: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        tail = request.url.path.rsplit("/", 1)[-1]
        requests.append((request.method, tail))
        if request.method != "GET":
            return httpx.Response(200, json={"ok": True})
        if tail == "machines":
            return httpx.Response(200, json=[entry] if healthy else [])
        if healthy:
            return httpx.Response(200, json=entry)
        return httpx.Response(200, content=body)

    before = await _everything_stored(pg_sessions)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        svc = MachineService(http_client=client)
        for healthy in (False, True):
            await run_once(svc, pg_sessions)
            assert await process_one(svc, pg_sessions) is None
            assert await _everything_stored(pg_sessions) == before

    # The POST is pass 2's readiness look at the assigned machine, which asks
    # Fly to change nothing; its answer here ({"ok": true}) is unknown and
    # changes nothing either.
    assert requests == [("GET", "machines"), ("GET", "m1"), ("GET", "machines"), ("POST", "exec")]


async def test_a_pop_held_past_the_deadline_sends_no_delete(
    pg_seed, pg_sessions, monkeypatch
):
    await pg_seed(make_machine("m1", pool="destroy_queue"))
    gate = Gate()
    monkeypatch.setattr(phases, "read_claim", gated(ops.read_claim, before=gate))
    svc = fly_service()
    processing = asyncio.create_task(process_one(svc, pg_sessions))
    try:
        await gate.reached()
        async with pg_sessions() as db:
            await db.execute(
                update(Machine).values(
                    state_changed_at=datetime.utcnow() - timedelta(seconds=100)
                )
            )
            await db.commit()
        gate.open()
        assert await asyncio.wait_for(processing, DEFAULT_TIMEOUT) == "m1"
    finally:
        processing.cancel()

    svc.destroy_machine.assert_not_called()
    stored = await _machine(pg_sessions, "m1")
    assert (stored.pool, stored.generation) == ("destroying", 1)


async def test_the_claims_age_is_read_from_the_database_clock(pg_seed, pg_sessions):
    async with pg_sessions() as db:
        now = await ops.db_utc_now(db)
    await pg_seed(
        make_machine(
            "m1", pool="destroying", state_changed_at=now - timedelta(seconds=20)
        )
    )

    left = await phases.claim_time_left(pg_sessions, "m1", "destroying", 0)

    assert 65 <= left <= 70


async def test_an_orphan_with_values_too_long_for_their_columns_is_adopted(
    pg_sessions, caplog
):
    """SQLite ignores lengths; here the insert would fail every pass."""
    entry = fly("m1", "started", region="x" * 20, private_ip="f" * 200)

    await run_once(fly_service([entry]), pg_sessions)

    stored = await _machine(pg_sessions, "m1")
    assert (stored.pool, stored.region, stored.ip) == (
        "destroy_queue",
        settings.default_region,
        None,
    )
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []


# ---------------------------------------------------------------------------
# A re-check that waits for the row
# ---------------------------------------------------------------------------


async def _lock_machines_table(db) -> None:
    """Even plain reads of the table wait until ``db``'s transaction ends."""
    await db.execute(text("LOCK TABLE machines IN ACCESS EXCLUSIVE MODE"))


async def test_the_claim_clock_is_read_after_any_wait_for_the_row(
    pg_seed, pg_sessions
):
    await pg_seed(make_machine("m1"))
    pids: list[int] = []

    async def read():
        async with _recording(pg_sessions, pids)() as db:
            return await ops.read_claim(db, "m1")

    async with pg_sessions() as holder:
        holder_pid = await backend_pid(holder)
        started = await ops.db_utc_now(holder)
        await _lock_machines_table(holder)
        reading = asyncio.create_task(read())
        try:
            await wait_until_blocked(pg_sessions, reading, pids, holder_pid)
            await asyncio.sleep(1)
            await holder.commit()
            found = await asyncio.wait_for(reading, DEFAULT_TIMEOUT)
        finally:
            reading.cancel()

    assert found[3] - started >= timedelta(seconds=0.9)


async def test_a_claim_that_expires_while_the_recheck_waits_sends_no_delete(
    pg_seed, pg_sessions, monkeypatch
):
    await pg_seed(make_machine("m1", pool="destroy_queue"))
    monkeypatch.setattr(phases, "DEADLINE_SECONDS", 2)
    monkeypatch.setattr(phases, "DEADLINE_MARGIN_SECONDS", 0.5)
    gate = Gate()
    monkeypatch.setattr(phases, "read_claim", gated(ops.read_claim, before=gate))
    svc = fly_service()
    processing = asyncio.create_task(process_one(svc, pg_sessions))
    try:
        await gate.reached()
        async with pg_sessions() as holder:
            await _lock_machines_table(holder)
            gate.open()
            await asyncio.sleep(2.5)  # past the claim's deadline
            assert not processing.done()
            await holder.commit()
        await asyncio.wait_for(processing, DEFAULT_TIMEOUT)
    finally:
        processing.cancel()

    svc.destroy_machine.assert_not_called()
    assert (await _machine(pg_sessions, "m1")).pool == "destroying"
