"""Session creation's bounds (F1): the overall deadline, the client-gone
checks around the commit that makes a session live, and the background
clean-up of a session committed for nobody.

Unit tier (SQLite, Fly mocked). The database's own timeouts and a real
stall are exercised in tests/pg/test_create_bounds.py."""

import asyncio
import logging

import pytest
from sqlalchemy import select

from app.db import operations as ops
from app.db import states
from app.db.models import Machine, PoolEvent, Session
from app.db.operations import create_machine_record, get_machine, get_session
from app.errors import install_log_record_request_id, request_id_var
from app.routers.sessions import create_session_error
from app.services import pool_manager
from app.services.pool_manager import (
    CLIENT_GONE,
    CREATE_DEADLINE,
    ClientGone,
    CreateTimedOut,
    LockBusy,
    PoolManager,
)
from app.workers import phases


def _pm(machine_svc, session_svc, proxy_svc, session_factory):
    return PoolManager(machine_svc, session_svc, proxy_svc, session_factory=session_factory)


async def drain(timeout: float = 10.0) -> None:
    """Wait for every background task a creation started."""
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while pool_manager.background_tasks():
        assert loop.time() < end, "background tasks still running"
        await asyncio.gather(*pool_manager.background_tasks(), return_exceptions=True)


def answers(*values):
    """An ``is_disconnected`` that answers ``values`` in turn, then the
    last one for ever. Records how often it was asked."""
    seen = []

    async def is_disconnected() -> bool:
        seen.append(len(seen))
        return values[min(len(seen) - 1, len(values) - 1)]

    is_disconnected.seen = seen
    return is_disconnected


async def only_cold(db_session, *ids):
    for machine_id in ids:
        await create_machine_record(
            db_session, machine_id=machine_id, fly_app="fleet-browsers", region="iad",
            size="shared-cpu-2x", image="test:latest", ip="fdaa::10", pool="cold",
        )
    await db_session.commit()


async def sessions_in(session_factory) -> list[Session]:
    async with session_factory() as db:
        return list((await db.execute(select(Session))).scalars().all())


# --- The deadline's budget ---


async def test_the_deadline_is_built_from_the_phase_budgets():
    one_cold_start = (
        ops.LOCK_TIMEOUT_SECONDS
        + phases.START_REQUEST_SECONDS
        + phases.START_WAIT_SECONDS
        + phases._WAIT_CLIENT_SLACK_SECONDS
        + phases.BROWSER_HEALTH_SECONDS  # the browser's boot
        + ops.LOCK_TIMEOUT_SECONDS
    )
    # The hot probe: two looks of at most 8 seconds (the bound every probe
    # caller uses) and the 3-second pause. Each look outlasts the exec's own
    # 5-second timeout, so Fly's 408 ("not ready") arrives before the look
    # is cut off as "unknown".
    from app.services import machine_service

    assert pool_manager.HOT_PROBE_SECONDS == phases.BROWSER_HEALTH_PROBE_SECONDS == 8
    assert pool_manager.HOT_PROBE_SECONDS > machine_service.READY_EXEC_TIMEOUT_SECONDS
    hot_probe = 2 * pool_manager.HOT_PROBE_SECONDS + pool_manager.HOT_RECHECK_PAUSE_SECONDS
    assert pool_manager.HOT_PROBE_BUDGET_SECONDS == hot_probe == 19
    one_hot_attempt = (
        ops.LOCK_TIMEOUT_SECONDS
        + pool_manager.HOT_CHECK_SECONDS
        + hot_probe
        + ops.LOCK_TIMEOUT_SECONDS
    )
    assert pool_manager.HOT_ATTEMPT_SECONDS == one_hot_attempt == 34
    assert pool_manager.COLD_ATTEMPT_SECONDS == one_cold_start == 135
    assert pool_manager.CREATE_DEADLINE_SECONDS == (
        2 * one_hot_attempt + one_cold_start + pool_manager.REGISTRATION_SECONDS
    ) == 213
    # The health wait has real margin over the boot seen on real Fly (25 to
    # 30 seconds), and the whole start fits in the starting deadline.
    assert phases.BROWSER_HEALTH_SECONDS >= 2 * 30
    assert (
        one_cold_start - 2 * ops.LOCK_TIMEOUT_SECONDS
        < phases.STARTING_DEADLINE_SECONDS - phases.DEADLINE_MARGIN_SECONDS
    )
    # The worst legitimate path: a first hot attempt that takes all of its
    # budget still leaves room for a second one, which also takes all of
    # it; that leaves exactly a cold start and registration, and no third
    # hot attempt begins.
    creation = pool_manager._Creation("s", 600, None)
    loop = asyncio.get_running_loop()
    both = pool_manager.HOT_ATTEMPT_SECONDS + pool_manager.COLD_ATTEMPT_SECONDS
    creation.ends_at = loop.time() + 0.5 + pool_manager.CREATE_DEADLINE_SECONDS - one_hot_attempt
    assert pool_manager._room_for(creation, both)
    creation.ends_at -= one_hot_attempt
    assert pool_manager._room_for(creation, pool_manager.COLD_ATTEMPT_SECONDS)
    assert not pool_manager._room_for(creation, both)
    # A lock wait that runs out is still reported as one, not as a
    # statement timeout.
    assert int(pool_manager.CREATE_STATEMENT_TIMEOUT.rstrip("s")) > ops.LOCK_TIMEOUT_SECONDS


# --- The client disconnects ---


async def test_a_client_gone_before_the_hot_commit_gets_nothing(
    db_session, session_factory, seed_machines, mock_machine_svc, mock_session_svc,
    mock_proxy_svc,
):
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    gone = answers(True)

    with pytest.raises(ClientGone, match="nothing was created"):
        await pm.create_session(ttl=600, api_key="k", is_disconnected=gone)
    await drain()

    assert gone.seen == [0]  # asked once, immediately before the commit
    assert await sessions_in(session_factory) == []
    async with session_factory() as db:
        hot = (await db.execute(select(Machine.id).where(Machine.pool == states.HOT))).scalars()
        assert sorted(hot) == ["m_hot1", "m_hot2"]
        assert (await get_machine(db, "m_hot1")).session_id is None
    mock_machine_svc.uncordon.assert_not_called()


async def test_a_client_gone_before_the_cold_commit_gets_nothing_and_the_machine_returns(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    await only_cold(db_session, "m_c1")
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    with pytest.raises(ClientGone, match="nothing was created"):
        await pm.create_session(ttl=600, is_disconnected=answers(True))
    await drain()

    assert await sessions_in(session_factory) == []
    mock_machine_svc.start_machine.assert_called_once_with("m_c1")
    # The started machine is stopped and back in the pool, as the machine of
    # an allocation that failed after its claim is.
    mock_machine_svc.stop_machine.assert_called_once_with("m_c1")
    async with session_factory() as db:
        machine = await get_machine(db, "m_c1")
        assert (machine.pool, machine.session_id) == (states.COLD, None)
    mock_machine_svc.uncordon.assert_not_called()


@pytest.mark.parametrize("gone_at", [1, 2], ids=["after-commit", "after-registration"])
async def test_a_session_committed_for_a_client_that_has_gone_is_released(
    db_session, session_factory, seed_machines, mock_machine_svc, mock_session_svc,
    mock_proxy_svc, gone_at,
):
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    gone = answers(*([False] * gone_at + [True]))

    with pytest.raises(ClientGone, match="is being ended"):
        await pm.create_session(ttl=600, is_disconnected=gone)
    await drain()

    [session] = await sessions_in(session_factory)
    assert (session.status, session.release_reason) == ("released", CLIENT_GONE)
    async with session_factory() as db:
        machine = await get_machine(db, session.machine_id)
        assert (machine.pool, machine.session_id) == (states.COLD, None)
        events = (await db.execute(select(PoolEvent.event_type))).scalars().all()
        assert events.count("session_released") == 1
    mock_machine_svc.stop_machine.assert_called_once_with(session.machine_id)
    if gone_at == 1:
        mock_machine_svc.uncordon.assert_not_called()


async def test_a_connected_client_is_asked_three_times_and_gets_its_session(
    db_session, session_factory, seed_machines, mock_machine_svc, mock_session_svc,
    mock_proxy_svc,
):
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    connected = answers(False)

    view = await pm.create_session(ttl=600, is_disconnected=connected)

    assert connected.seen == [0, 1, 2]  # before the commit, after it, once routable
    [session] = await sessions_in(session_factory)
    assert (session.id, session.status) == (view["id"], "live")
    assert pool_manager.background_tasks() == set()


async def test_a_check_that_fails_counts_as_connected(
    db_session, session_factory, seed_machines, mock_machine_svc, mock_session_svc,
    mock_proxy_svc, caplog,
):
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    async def broken() -> bool:
        raise RuntimeError("receive channel gone")

    view = await pm.create_session(ttl=600, is_disconnected=broken)

    assert view["status"] == "live"
    assert "could not tell whether the client is still connected" in caplog.text


async def test_the_log_lines_carry_the_request_id(
    db_session, session_factory, seed_machines, mock_machine_svc, mock_session_svc,
    mock_proxy_svc, caplog,
):
    install_log_record_request_id()
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    caplog.set_level(logging.INFO, logger="app.services.pool_manager")
    token = request_id_var.set("req-f1-1")
    try:
        with pytest.raises(ClientGone):
            await pm.create_session(ttl=600, is_disconnected=answers(False, True))
        await drain()
    finally:
        request_id_var.reset(token)

    lines = [r for r in caplog.records if r.name == "app.services.pool_manager"]
    # The decision, and the background release's outcome.
    assert any("not handed out" in r.getMessage() for r in lines)
    assert any("ended (client_gone)" in r.getMessage() for r in lines)
    assert {r.request_id for r in lines} == {"req-f1-1"}


# --- The deadline ---


async def test_past_the_deadline_before_any_commit_nothing_is_created(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
    monkeypatch,
):
    await only_cold(db_session, "m_c1")
    monkeypatch.setattr(pool_manager, "CREATE_DEADLINE_SECONDS", 0.3)
    never = asyncio.Event()

    async def hangs(machine_id):
        await never.wait()

    mock_machine_svc.start_machine.side_effect = hangs
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    loop = asyncio.get_running_loop()
    began = loop.time()

    with pytest.raises(CreateTimedOut, match="within 0.3 seconds; no session was created") as e:
        await pm.create_session(ttl=600)
    took = loop.time() - began
    await drain()

    assert e.value.stage == "nothing"
    assert 0.3 <= took < 1.0
    assert await sessions_in(session_factory) == []
    async with session_factory() as db:
        # Claimed and left in flight, for the dead watcher, as after any
        # interrupted Fly call.
        assert (await get_machine(db, "m_c1")).pool == states.STARTING


async def test_past_the_deadline_after_the_commit_the_session_is_released(
    db_session, session_factory, seed_machines, mock_machine_svc, mock_session_svc,
    mock_proxy_svc, monkeypatch,
):
    await db_session.commit()
    monkeypatch.setattr(pool_manager, "CREATE_DEADLINE_SECONDS", 0.3)
    never = asyncio.Event()

    async def hangs(machine_id):
        await never.wait()

    mock_machine_svc.uncordon.side_effect = hangs
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    with pytest.raises(CreateTimedOut, match="was not handed out and is being ended") as e:
        await pm.create_session(ttl=600)
    await drain()

    assert e.value.stage == "committed"
    [session] = await sessions_in(session_factory)
    assert (session.status, session.release_reason) == ("released", CREATE_DEADLINE)
    async with session_factory() as db:
        machine = await get_machine(db, session.machine_id)
        assert (machine.pool, machine.session_id) == (states.COLD, None)


async def test_within_the_deadline_nothing_changes(
    db_session, session_factory, seed_machines, mock_machine_svc, mock_session_svc,
    mock_proxy_svc,
):
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    view = await pm.create_session(ttl=600)
    assert view["status"] == "live"
    await drain()
    [session] = await sessions_in(session_factory)
    assert session.status == "live"


# --- Ending a session committed for nobody ---


async def test_ending_retries_a_busy_database(
    db_session, session_factory, seed_machines, seed_sessions, mock_machine_svc,
    mock_session_svc, mock_proxy_svc, monkeypatch,
):
    await db_session.commit()
    monkeypatch.setattr(pool_manager, "ORPHAN_PAUSE_SECONDS", 0.01)
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    real = pm.begin_release
    calls = []

    async def busy_twice(*args, **kwargs):
        calls.append(kwargs.get("sessions"))
        if len(calls) <= 2:
            raise LockBusy()
        return await real(*args, **kwargs)

    monkeypatch.setattr(pm, "begin_release", busy_twice)

    outcome = await pm._end_orphan(
        "sess_test1", "m_assigned", CLIENT_GONE, commit_unknown=True, ttl=600
    )

    assert outcome == pool_manager.RELEASED
    assert len(calls) == 3 and all(c is not None for c in calls)
    async with session_factory() as db:
        session = await get_session(db, "sess_test1")
        assert (session.status, session.release_reason) == ("released", CLIENT_GONE)


async def test_ending_finishes_the_stop_an_attempt_cut_off_after_its_commit_left(
    db_session, session_factory, seed_machines, seed_sessions, mock_machine_svc,
    mock_session_svc, mock_proxy_svc, monkeypatch,
):
    """The first attempt's phase 1 commits (session released, machine
    claimed stopping) and is then cut off before any stop. The retry finds
    the session already ended with its own reason, and its own claim on the
    machine, and stops the machine."""
    await db_session.commit()
    monkeypatch.setattr(pool_manager, "ORPHAN_PAUSE_SECONDS", 0.01)
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    real = pm.begin_release
    calls = []

    async def committed_then_cut_off(*args, **kwargs):
        calls.append(1)
        start = await real(*args, **kwargs)
        if len(calls) == 1:
            raise TimeoutError("cut off after the commit")
        return start

    monkeypatch.setattr(pm, "begin_release", committed_then_cut_off)

    outcome = await pm._end_orphan(
        "sess_test1", "m_assigned", CLIENT_GONE, commit_unknown=False, ttl=600
    )

    assert outcome == pool_manager.RELEASED and len(calls) == 2
    mock_machine_svc.stop_machine.assert_called_once_with("m_assigned")
    async with session_factory() as db:
        machine = await get_machine(db, "m_assigned")
        assert (machine.pool, machine.session_id) == (states.COLD, None)


async def test_ending_leaves_a_session_ended_by_someone_else_alone(
    db_session, session_factory, seed_machines, seed_sessions, mock_machine_svc,
    mock_session_svc, mock_proxy_svc, caplog,
):
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    await pm.release_session("sess_test1", reason="user_release")
    mock_machine_svc.stop_machine.reset_mock()
    caplog.set_level(logging.INFO, logger="app.services.pool_manager")

    outcome = await pm._end_orphan(
        "sess_test1", "m_assigned", CLIENT_GONE, commit_unknown=False, ttl=600
    )

    assert outcome == pool_manager.ALREADY_ENDED
    mock_machine_svc.stop_machine.assert_not_called()
    assert "no longer live (released, reason user_release)" in caplog.text


async def test_shutdown_waits_for_creation_clean_ups_before_closing_the_client(
    tmp_path, monkeypatch
):
    """The lifespan's shutdown waits for the clean-ups a creation left
    running (bounded), cancels what is still running at the bound, and only
    then closes the HTTP client and disposes of the engine."""
    from types import SimpleNamespace

    from app import main
    from app.workers.leader import LeaderLease
    from tests.leader_support import FakeClock
    from tests.worker_support import file_engine, sessions_for

    monkeypatch.setattr(main, "CREATION_CLEANUP_SECONDS", 0.6)
    database = await file_engine(tmp_path / "shutdown.db")
    lease = LeaderLease(sessions_for(database), holder="a", clock=FakeClock())
    seen = {}

    class Engine:
        async def dispose(self):
            seen["disposed"] = True

    async def idle(*args, leadership):
        await asyncio.Event().wait()

    for name in (
        "ttl_enforcer_loop", "replenisher_loop",
        "destroy_processor_loop", "dead_watcher_loop",
    ):
        monkeypatch.setattr(main, name, idle)
    monkeypatch.setattr(main, "LeaderLease", lambda: lease)
    monkeypatch.setattr(main, "engine", Engine())
    monkeypatch.setattr(main.sessions, "set_pool_manager", lambda pm: None)
    monkeypatch.setattr(main.ui, "set_services", lambda *a: None)
    app = SimpleNamespace(state=SimpleNamespace())

    async def quick_clean_up():
        await asyncio.sleep(0.2)
        seen["client closed when the clean-up ended"] = app.state.http_client.is_closed
        seen["disposed when the clean-up ended"] = seen.get("disposed", False)

    async def stuck_clean_up():
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            seen["stuck one cancelled; client closed then"] = app.state.http_client.is_closed
            raise

    loop = asyncio.get_running_loop()
    try:
        async with main.lifespan(app):
            pool_manager._spawn(quick_clean_up(), name="quick")
            pool_manager._spawn(stuck_clean_up(), name="stuck")
            began = loop.time()
        took = loop.time() - began
    finally:
        await database.dispose()

    assert seen == {
        "client closed when the clean-up ended": False,
        "disposed when the clean-up ended": False,
        "stuck one cancelled; client closed then": False,
        "disposed": True,
    }
    assert app.state.http_client.is_closed
    assert 0.25 <= took < 0.6 + 0.5
    assert pool_manager.background_tasks() == set()


async def test_ending_gives_up_after_the_ttl(
    session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc, monkeypatch,
    caplog,
):
    monkeypatch.setattr(pool_manager, "ORPHAN_PAUSE_SECONDS", 0.05)
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    async def unreachable(*args, **kwargs):
        raise ConnectionError("database unreachable")

    monkeypatch.setattr(pm, "begin_release", unreachable)

    outcome = await pm._end_orphan("s1", "m1", CREATE_DEADLINE, commit_unknown=False, ttl=0.2)

    assert outcome == "gave_up"
    assert "stays live until its TTL" in caplog.text


async def test_ending_a_session_that_was_never_committed_does_nothing(
    session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    outcome = await pm._end_orphan("nope", None, CLIENT_GONE, commit_unknown=True, ttl=60)
    assert outcome == pool_manager.NOT_FOUND
    mock_machine_svc.stop_machine.assert_not_called()


# --- The answers ---


@pytest.mark.parametrize(
    "error, status, code",
    [
        (CreateTimedOut(90, "nothing"), 504, "session_create_timeout"),
        (ClientGone("gone"), 499, "client_gone"),
    ],
)
def test_the_answers(error, status, code):
    answer = create_session_error(error)
    assert (answer.status_code, answer.code) == (status, code)
    assert answer.detail == str(error)


def test_the_timeout_says_what_became_of_the_session():
    assert "no session was created" in str(CreateTimedOut(90, "nothing"))
    assert "ended as soon as the database answers" in str(CreateTimedOut(90, "committing"))
    assert "is being ended" in str(CreateTimedOut(90, "committed"))
    assert str(CreateTimedOut(90, "nothing")).startswith(
        "Session creation did not finish within 90 seconds"
    )


async def test_the_route_passes_its_disconnect_check(monkeypatch):
    from httpx import ASGITransport, AsyncClient

    from app.config import settings
    from app.main import app
    from app.routers import sessions as sessions_router

    seen = {}

    class Recorder:
        async def create_session(self, **kwargs):
            seen.update(kwargs)
            # Asked from a task of its own, as the creation task that
            # PoolManager.create_session starts asks it.
            seen["answer"] = await asyncio.create_task(kwargs["is_disconnected"]())
            raise CreateTimedOut(90, "nothing")

    monkeypatch.setattr(sessions_router, "_pool_manager", Recorder())
    monkeypatch.setattr(settings, "api_keys", "k1")
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
        r = await client.post("/sessions", json={}, headers={"Authorization": "Bearer k1"})

    assert r.status_code == 504
    assert r.json()["code"] == "session_create_timeout"
    assert seen["answer"] is False  # still connected while it asked
    assert seen["api_key"] == "k1"


async def test_the_real_app_tells_the_route_when_its_client_has_gone(monkeypatch):
    """Through the real app, middleware and all, served by uvicorn: a client
    that sends ``POST /sessions`` and hangs up is seen as gone by the check
    the route passes down. (A ``BaseHTTPMiddleware`` anywhere in the stack
    would make it answer False for ever.)"""
    import socket

    import uvicorn

    from app.config import settings
    from app.main import app
    from app.routers import sessions as sessions_router

    gone = asyncio.Event()
    asked = []

    class Waiter:
        async def create_session(self, **kwargs):
            check = kwargs["is_disconnected"]
            for _ in range(200):
                # From a task of its own, as the creation task asks it.
                answer = await asyncio.create_task(check())
                asked.append(answer)
                if answer:
                    gone.set()
                    raise ClientGone("gone")
                await asyncio.sleep(0.02)
            raise CreateTimedOut(4, "nothing")

    monkeypatch.setattr(sessions_router, "_pool_manager", Waiter())
    monkeypatch.setattr(settings, "api_keys", "k1")
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="warning"))
    serving = asyncio.create_task(server.serve(sockets=[sock]))
    try:
        while not server.started:
            await asyncio.sleep(0.01)
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        body = b"{}"
        writer.write(
            b"POST /sessions HTTP/1.1\r\nHost: t\r\nAuthorization: Bearer k1\r\n"
            b"Content-Type: application/json\r\nContent-Length: 2\r\n\r\n" + body
        )
        await writer.drain()
        await asyncio.sleep(0.2)
        assert not gone.is_set() and asked and not any(asked)  # connected so far
        writer.close()
        await asyncio.wait_for(gone.wait(), 5)
    finally:
        server.should_exit = True
        await asyncio.wait_for(serving, 10)


async def test_bounded_sessions_change_nothing_on_sqlite(session_factory):
    bounded = ops.bounded_sessions(
        session_factory, statement_timeout="10s", idle_timeout="10s"
    )
    async with bounded() as db:
        assert (await db.execute(select(Machine.id))).all() == []


@pytest.mark.parametrize("who_cancels", ["server-drain", "the-wait-itself"])
async def test_the_shutdown_wait_covers_clean_ups_started_while_it_runs(who_cancels):
    """A creation cut off (by the server's drain, or by the wait itself at
    its bound) starts its clean-up only as it unwinds, after the wait
    began: that clean-up is waited for too."""
    done = asyncio.Event()

    async def clean_up():
        await asyncio.sleep(0.1)
        done.set()

    async def creation():
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            pool_manager._spawn(clean_up(), name="clean-up")
            raise

    task = pool_manager._keep(asyncio.create_task(creation(), name="creation"))
    await asyncio.sleep(0)
    if who_cancels == "server-drain":
        task.cancel()
    cancelled = await pool_manager.drain_background(0.8)

    assert done.is_set()
    assert cancelled == (1 if who_cancels == "the-wait-itself" else 0)
    assert pool_manager.background_tasks() == set()


async def test_ending_finishes_the_stop_a_failed_allocations_clean_up_left(
    db_session, session_factory, seed_machines, seed_sessions, mock_machine_svc,
    mock_session_svc, mock_proxy_svc,
):
    """A failed allocation's own clean-up (_abandon) committed its phase 1
    (session released, allocation_failed; machine stopping) and was cut off
    by the deadline before the stop: the creation's clean-up finishes it."""
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    start = await pm.begin_release("sess_test1", pool_manager.ALLOCATION_FAILED)
    assert start.claim is not None
    mock_machine_svc.stop_machine.assert_not_called()

    outcome = await pm._end_orphan(
        "sess_test1", "m_assigned", CREATE_DEADLINE, commit_unknown=False, ttl=600
    )

    assert outcome == pool_manager.RELEASED
    mock_machine_svc.stop_machine.assert_called_once_with("m_assigned")
    async with session_factory() as db:
        machine = await get_machine(db, "m_assigned")
        assert (machine.pool, machine.session_id) == (states.COLD, None)
