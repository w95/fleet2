"""Unit tests of the three-phase request flows: the cold-start retry and
budget, the release poll, expiry, the TTL enforcer and the routes.

Each test uses a SQLite *file* (see worker_support): its sessions have
connections of their own, so a Fly mock can prove what was committed before
it was called. Row locks and interleavings are in tests/pg/test_phased_flows.py.
"""

import asyncio
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select, update

from app.config import settings
from app.db import operations as ops
from app.db import states
from app.db.engine import get_db
from app.db.models import Machine, PoolConfig, PoolEvent, Session
from app.main import app
from app.routers.sessions import set_pool_manager
from app.routers.ui import set_services
from app.services import machine_flows, pool_manager
from app.services.machine_flows import PoolPaused
from app.services.machine_service import FlyResponseError
from app.services.pool_manager import (
    ALREADY_ENDED,
    NOT_EXPIRED,
    RELEASED,
    NoMachines,
    PoolManager,
)
from app.services.proxy_service import ProxyService
from app.workers import phases, ttl_enforcer
from app.workers.phases import Claim, FlyCallFailed
from tests.worker_support import (
    ago,
    commit,
    events,
    file_engine,
    flow_service,
    machine,
    row,
    session_row,
    sessions_for,
    transitions,
)


@pytest_asyncio.fixture
async def factory(tmp_path):
    engine = await file_engine(tmp_path / "flows.db")
    yield sessions_for(engine)
    await engine.dispose()


def make_pm(svc, factory) -> PoolManager:
    return PoolManager(svc, MagicMock(), ProxyService(svc), session_factory=factory)


def live_session(session_id, machine_id, *, expires_in=600, api_key="k") -> Session:
    now = datetime.utcnow()
    return Session(
        id=session_id,
        machine_id=machine_id,
        status="live",
        api_key=api_key,
        ttl=600,
        started_at=now,
        expires_at=now + timedelta(seconds=expires_in),
    )


async def set_pool(factory, machine_id, pool):
    """Move a row behind the code's back, as another actor would."""
    async with factory() as db:
        await db.execute(update(Machine).where(Machine.id == machine_id).values(pool=pool))
        await db.commit()


# ---------------------------------------------------------------------------
# Cold-start retry
# ---------------------------------------------------------------------------


async def test_cold_start_retry_never_repeats_a_machine(factory):
    """Each failed start is followed by a machine not tried yet, even when the
    failed one is cold again (the watcher recovered it meanwhile): ``exclude``
    is what keeps it from being picked a second time."""
    await commit(factory, *(machine(f"m{i}", "cold") for i in range(4)))
    svc = flow_service()
    tried: list[str] = []

    async def fail_and_recover(machine_id):
        tried.append(machine_id)
        await set_pool(factory, machine_id, "cold")
        raise RuntimeError("Fly refused")

    svc.start_machine.side_effect = fail_and_recover

    with pytest.raises(NoMachines):
        await make_pm(svc, factory).create_session(ttl=300)

    assert len(tried) == 3 and len(set(tried)) == 3


async def test_a_failed_start_moves_on_and_leaves_that_machine_starting(factory):
    await commit(factory, machine("m1", "cold"), machine("m2", "cold"))
    svc = flow_service()
    tried: list[str] = []

    async def first_fails(machine_id):
        tried.append(machine_id)
        if len(tried) == 1:
            raise RuntimeError("Fly refused")

    svc.start_machine.side_effect = first_fails

    result = await make_pm(svc, factory).create_session(ttl=300)

    failed, worked = tried
    assert result["machine_id"] == worked
    assert (await row(factory, failed)).pool == states.STARTING
    assert (await row(factory, failed)).session_id is None
    assert (await row(factory, worked)).pool == states.ASSIGNED


async def test_a_failed_wait_moves_on_too(factory):
    await commit(factory, machine("m1", "cold"), machine("m2", "cold"))
    svc = flow_service()
    svc.wait_for_state.side_effect = [False, True]

    result = await make_pm(svc, factory).create_session(ttl=300)

    assert svc.start_machine.await_count == 2
    other = "m1" if result["machine_id"] == "m2" else "m2"
    assert (await row(factory, other)).pool == states.STARTING


async def test_a_claim_taken_over_during_the_start_moves_on(factory):
    """The first machine is queued for destroy while its start is in flight
    (pool stop, say): its phase 3 is refused, no session is written for it,
    and the next machine is tried."""
    await commit(factory, machine("m1", "cold"), machine("m2", "cold"))
    svc = flow_service()
    tried: list[str] = []

    async def first_taken_over(machine_id):
        tried.append(machine_id)
        if len(tried) == 1:
            await set_pool(factory, machine_id, states.DESTROY_QUEUE)

    svc.start_machine.side_effect = first_taken_over

    result = await make_pm(svc, factory).create_session(ttl=300)

    taken, worked = tried
    assert result["machine_id"] == worked
    assert (await row(factory, taken)).pool == states.DESTROY_QUEUE
    async with factory() as db:
        sessions = (await db.execute(select(Session))).scalars().all()
    assert [s.machine_id for s in sessions] == [worked]


async def test_a_database_error_after_the_start_aborts_without_trying_another(
    factory, monkeypatch
):
    await commit(factory, *(machine(f"m{i}", "cold") for i in range(3)))
    svc = flow_service()

    async def boom(*args, **kwargs):
        raise RuntimeError("database went away")

    monkeypatch.setattr(ops, "record_boot_metric", boom)

    with pytest.raises(RuntimeError, match="database went away"):
        await make_pm(svc, factory).create_session(ttl=300)

    svc.start_machine.assert_awaited_once()
    async with factory() as db:
        pools = sorted((await db.execute(select(Machine.pool))).scalars().all())
        assert (await db.execute(select(Session.id))).first() is None
    assert pools == ["cold", "cold", "starting"]


async def test_a_database_error_in_the_claim_aborts_without_a_start(factory, monkeypatch):
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()

    async def boom(*args, **kwargs):
        raise RuntimeError("database went away")

    monkeypatch.setattr(ops, "claim_cold_machine", boom)

    with pytest.raises(RuntimeError, match="database went away"):
        await make_pm(svc, factory).create_session(ttl=300)
    svc.start_machine.assert_not_called()


async def test_cold_start_is_committed_before_the_start_is_sent(factory):
    """Phase 1 is its own transaction: another connection sees ``starting``
    when the start request goes out."""
    await commit(factory, machine("m1", "cold"))
    svc = flow_service()
    seen = []

    async def start(machine_id):
        seen.append((await row(factory, machine_id)).pool)

    svc.start_machine.side_effect = start

    await make_pm(svc, factory).create_session(ttl=300)

    assert seen == [states.STARTING]


# ---------------------------------------------------------------------------
# Cold-start budget (phases.start_and_wait)
# ---------------------------------------------------------------------------


# Ages below are given as time to the starting deadline (150s).
DL = phases.STARTING_DEADLINE_SECONDS


async def starting_claim(factory, age: float) -> Claim:
    await commit(
        factory,
        machine("m1", "starting", generation=1, state_changed_at=ago(age)),
    )
    return Claim("m1", states.STARTING, 1)


async def test_a_fresh_claim_starts_and_waits_for_the_full_wait(factory):
    claim = await starting_claim(factory, 0)
    svc = flow_service()

    assert await phases.start_and_wait(factory, svc, claim) is True

    svc.start_machine.assert_awaited_once_with("m1")
    assert svc.wait_for_state.await_args.kwargs["timeout"] == phases.START_WAIT_SECONDS


async def test_the_wait_asks_for_no_more_than_the_claim_has_left(factory):
    """20s to the deadline, less the 5s margin, so about 15s for the
    start and the wait together; the wait asks for min(30, left - 5)."""
    claim = await starting_claim(factory, DL - 20)
    svc = flow_service()

    await phases.start_and_wait(factory, svc, claim)

    timeout = svc.wait_for_state.await_args.kwargs["timeout"]
    assert 8 <= timeout <= 9, timeout


async def test_a_claim_too_old_sends_nothing(factory):
    claim = await starting_claim(factory, DL + 10)
    svc = flow_service()

    assert await phases.start_and_wait(factory, svc, claim) is False

    svc.start_machine.assert_not_called()
    svc.wait_for_state.assert_not_called()


async def test_a_claim_inside_the_margin_sends_nothing(factory):
    """2s left, which is under the 5s margin."""
    claim = await starting_claim(factory, DL - 2)
    svc = flow_service()

    assert await phases.start_and_wait(factory, svc, claim) is False
    svc.start_machine.assert_not_called()


async def test_a_slow_start_leaves_too_little_time_and_does_not_wait(factory):
    """12s to the deadline: about 7s for the whole phase. A start that takes 1.2s leaves
    under 6s, which cannot hold the wait plus its 5s slack."""
    claim = await starting_claim(factory, DL - 12)
    svc = flow_service()

    async def slow_start(machine_id):
        await asyncio.sleep(1.2)

    svc.start_machine.side_effect = slow_start

    with pytest.raises(FlyCallFailed, match="no time left"):
        await phases.start_and_wait(factory, svc, claim)

    svc.wait_for_state.assert_not_called()


async def test_a_fast_start_in_the_same_window_still_waits(factory):
    """The control of the test above: only the start's slowness changes it."""
    claim = await starting_claim(factory, DL - 12)
    svc = flow_service()

    assert await phases.start_and_wait(factory, svc, claim) is True
    assert 1 <= svc.wait_for_state.await_args.kwargs["timeout"] <= 2


async def test_a_start_that_hangs_ends_with_the_claims_window(factory):
    """6s to the deadline: the whole phase ends in about a second; a start request that
    never answers is cut off there, not after its own 30 seconds."""
    claim = await starting_claim(factory, DL - 6)
    svc = flow_service()

    async def hang(machine_id):
        await asyncio.sleep(60)

    svc.start_machine.side_effect = hang

    with pytest.raises(FlyCallFailed):
        await asyncio.wait_for(phases.start_and_wait(factory, svc, claim), 5)
    svc.wait_for_state.assert_not_called()


async def test_a_wait_that_hangs_ends_with_the_claims_window(factory):
    """12s to the deadline: the whole phase has about 7s. The start returns at once and
    leaves room for a 1s wait; a wait that never answers is cut off by the
    window, not left to its own bound."""
    claim = await starting_claim(factory, DL - 12)
    svc = flow_service()

    async def hang(machine_id, state, timeout=None):
        await asyncio.sleep(60)

    svc.wait_for_state.side_effect = hang

    with pytest.raises(FlyCallFailed):
        await asyncio.wait_for(phases.start_and_wait(factory, svc, claim), 12)
    svc.start_machine.assert_awaited_once()


async def test_a_wait_that_reports_not_started_fails_the_phase(factory):
    claim = await starting_claim(factory, 0)
    svc = flow_service()
    svc.wait_for_state.return_value = False

    with pytest.raises(FlyCallFailed):
        await phases.start_and_wait(factory, svc, claim)


async def test_the_start_is_not_sent_when_the_claim_was_taken_over(factory):
    claim = await starting_claim(factory, 0)
    await set_pool(factory, "m1", states.DESTROY_QUEUE)
    svc = flow_service()

    assert await phases.start_and_wait(factory, svc, claim) is False
    svc.start_machine.assert_not_called()


# ---------------------------------------------------------------------------
# Release: the poll bound and an unreadable answer
# ---------------------------------------------------------------------------


# The release limit under ``short_poll``: a stop that never confirms is
# retried until then.
SHORT_RELEASE_LIMIT = 2.5


@pytest.fixture
def short_poll(monkeypatch):
    """A 0.4s poll bound with 50ms between reads, for the stop poll of every
    release (the bound is a default argument, so the poll is wrapped); a
    release limit of ``SHORT_RELEASE_LIMIT`` with 0.5s of it kept for phase
    3, and pauses of 50 to 200ms between failed stops."""
    original = phases.poll_until_stopped

    async def short(machine_svc, machine_id, seconds, **kwargs):
        return await original(machine_svc, machine_id, min(seconds, 0.4), interval=0.05)

    monkeypatch.setattr(machine_flows, "poll_until_stopped", short)
    monkeypatch.setattr(machine_flows, "RELEASE_LIMIT_SECONDS", SHORT_RELEASE_LIMIT)
    monkeypatch.setattr(machine_flows, "_PHASE3_RESERVE_SECONDS", 0.5)
    monkeypatch.setattr(machine_flows, "STOP_RETRY_PAUSE_SECONDS", 0.05)
    monkeypatch.setattr(machine_flows, "STOP_RETRY_PAUSE_MAX_SECONDS", 0.2)


async def assigned(factory, expires_in=600):
    await commit(
        factory,
        machine("m1", "assigned", session_id="s1"),
        live_session("s1", "m1", expires_in=expires_in),
    )


async def test_release_waits_for_stopped_then_marks_cold(factory, short_poll):
    await assigned(factory)
    svc = flow_service()
    svc.find_machine.side_effect = [
        {"id": "m1", "state": "stopping"},
        {"id": "m1", "state": "stopping"},
        {"id": "m1", "state": "stopped"},
    ]

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert (result.outcome, result.machine) == (RELEASED, machine_flows.COLD)
    assert svc.find_machine.await_count == 3
    assert (await row(factory, "m1")).pool == states.COLD
    assert await transitions(factory, "m1") == [
        ("assigned", "stopping", "session_released: user_release"),
        ("stopping", "cold", "session_released: user_release"),
    ]


async def test_release_at_the_poll_bound_leaves_the_machine_stopping(factory, short_poll):
    """A stop Fly accepts but never carries out is sent again after each
    poll, until the release's limit. The session is released either way;
    the machine stays stopping for the dead watcher, and is never written
    cold on a guess."""
    await assigned(factory)
    svc = flow_service(state="stopping")
    loop = asyncio.get_running_loop()
    began = loop.time()

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert loop.time() - began < SHORT_RELEASE_LIMIT + 0.5
    assert (result.outcome, result.machine) == (RELEASED, machine_flows.STOPPING)
    assert result.stop_confirmed is False
    # 0.4s polls in a 2s phase 2: the stop went out again after each.
    assert svc.stop_machine.await_count >= 3
    machine_row = await row(factory, "m1")
    assert (machine_row.pool, machine_row.session_id) == (states.STOPPING, None)
    assert (await session_row(factory, "s1")).status == "released"


UNUSABLE = [
    pytest.param(FlyResponseError("not a machine"), id="fly-response-error"),
    pytest.param(RuntimeError("connection reset"), id="exception"),
    pytest.param({"id": "m1"}, id="no-state"),
    pytest.param({"state": ""}, id="empty-state"),
    pytest.param({"unexpected": True}, id="garbled-dict"),
    pytest.param({"id": "m1", "state": "started"}, id="still-started"),
    pytest.param(None, id="404"),
]


@pytest.mark.parametrize("answer", UNUSABLE)
async def test_an_unusable_poll_answer_never_marks_the_machine_cold(
    factory, short_poll, answer
):
    await assigned(factory)
    svc = flow_service()
    svc.find_machine.side_effect = None
    if isinstance(answer, Exception):
        svc.find_machine.side_effect = answer
    else:
        svc.find_machine.return_value = answer

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert result.machine == machine_flows.STOPPING
    assert (await row(factory, "m1")).pool == states.STOPPING


async def test_polling_goes_on_after_an_unreadable_answer(factory, short_poll):
    await assigned(factory)
    svc = flow_service()
    svc.find_machine.side_effect = [
        RuntimeError("connection reset"),
        FlyResponseError("garbled"),
        {"id": "m1", "state": "stopped"},
    ]

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert result.machine == machine_flows.COLD


async def test_release_is_committed_before_fly_is_called(factory, short_poll):
    """Phase 1 commits the session ended and the machine ``stopping`` before
    the cordon goes out."""
    await assigned(factory)
    svc = flow_service()
    seen = []

    async def cordon(machine_id):
        seen.append(
            ((await session_row(factory, "s1")).status, (await row(factory, "m1")).pool)
        )

    svc.cordon.side_effect = cordon

    await make_pm(svc, factory).release_session("s1", "user_release")

    assert seen == [("released", "stopping")]


async def test_a_failed_cordon_still_stops_the_machine(factory, short_poll):
    await assigned(factory)
    svc = flow_service()
    svc.cordon.side_effect = RuntimeError("cordon failed")

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    svc.stop_machine.assert_awaited_once_with("m1")
    assert result.machine == machine_flows.COLD


async def test_a_stop_that_keeps_failing_is_retried_until_the_limit(factory, short_poll):
    """Every attempt fails: the stop is sent again after a pause in which
    the machine is only read, until the release's limit; the answer comes
    within it, not confirmed, and the machine stays stopping."""
    await assigned(factory)
    svc = flow_service(state="started")
    svc.stop_machine.side_effect = RuntimeError("stop failed")
    loop = asyncio.get_running_loop()
    began = loop.time()

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert loop.time() - began < SHORT_RELEASE_LIMIT + 0.5
    assert (result.outcome, result.machine) == (RELEASED, machine_flows.STOPPING)
    assert result.stop_confirmed is False
    assert svc.stop_machine.await_count >= 5
    assert svc.find_machine.await_count >= svc.stop_machine.await_count - 1
    svc.cordon.assert_awaited_once_with("m1")
    assert (await row(factory, "m1")).pool == states.STOPPING


def machine_that_stops(*, fail_first: int = 0, hang_first: int = 0) -> MagicMock:
    """A Fly whose machine reads ``started`` until a stop succeeds, then
    ``stopped``. The first ``hang_first`` stops hang, the next
    ``fail_first`` fail."""
    svc = flow_service()
    state = "started"

    async def stop(machine_id):
        nonlocal state
        attempt = svc.stop_machine.await_count
        if attempt <= hang_first:
            await asyncio.sleep(10)
        if attempt <= hang_first + fail_first:
            raise RuntimeError("stop failed")
        state = "stopped"

    async def find(machine_id):
        return {"id": machine_id, "state": state}

    svc.stop_machine.side_effect = stop
    svc.find_machine.side_effect = find
    return svc


async def test_a_stop_that_fails_once_is_retried_and_confirmed(factory, short_poll):
    await assigned(factory)
    svc = machine_that_stops(fail_first=1)

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert (result.outcome, result.machine) == (RELEASED, machine_flows.COLD)
    assert result.stop_confirmed is True
    assert svc.stop_machine.await_count == 2
    assert (await row(factory, "m1")).pool == states.COLD


async def test_a_failed_stop_that_stopped_the_machine_anyway_is_not_sent_again(
    factory, short_poll
):
    """The read during the pause sees the machine stopped: nothing more is
    sent, and the stop is confirmed."""
    await assigned(factory)
    svc = flow_service(state="stopped")
    svc.stop_machine.side_effect = RuntimeError("timed out after Fly took it")

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert result.machine == machine_flows.COLD
    svc.stop_machine.assert_awaited_once_with("m1")


async def test_a_takeover_between_stop_attempts_ends_the_retries(factory, short_poll):
    """The dead watcher (or pool stop) takes the row over after the first
    attempt failed: the next attempt's re-check refuses, nothing more is
    sent, and the row is left as the taker left it."""
    await assigned(factory)
    svc = flow_service(state="started")

    async def fail_then_taken_over(machine_id):
        await set_pool(factory, machine_id, states.DESTROY_QUEUE)
        raise RuntimeError("stop failed")

    svc.stop_machine.side_effect = fail_then_taken_over

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert (result.outcome, result.machine) == (RELEASED, machine_flows.TAKEN_OVER)
    assert result.stop_confirmed is False
    svc.stop_machine.assert_awaited_once_with("m1")
    assert (await row(factory, "m1")).pool == states.DESTROY_QUEUE


async def test_a_stop_that_hangs_is_cut_and_sent_again(factory, short_poll, monkeypatch):
    """One stop request gets ``STOP_REQUEST_SECONDS``: a hung one is cut
    off and another sent within the limit."""
    monkeypatch.setattr(machine_flows, "STOP_REQUEST_SECONDS", 0.3)
    await assigned(factory)
    svc = machine_that_stops(hang_first=1)

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert result.machine == machine_flows.COLD
    assert svc.stop_machine.await_count == 2


async def test_a_claim_too_old_for_another_attempt_is_not_reported_taken_over(
    factory, short_poll, monkeypatch
):
    await assigned(factory)
    svc = flow_service(state="started")
    svc.stop_machine.side_effect = RuntimeError("stop failed")
    original = phases.claim_window
    windows = 0

    async def second_has_no_time(*args, **kwargs):
        nonlocal windows
        windows += 1
        # The cordon's and the first stop's windows, then none: as for a
        # claim past its deadline.
        return await original(*args, **kwargs) if windows <= 2 else None

    monkeypatch.setattr(phases, "claim_window", second_has_no_time)

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert result.machine == machine_flows.STOPPING
    svc.stop_machine.assert_awaited_once_with("m1")
    assert (await row(factory, "m1")).pool == states.STOPPING


async def test_the_enforcer_retries_a_failed_stop_while_it_leads(factory, short_poll):
    """The TTL enforcer's stops are the same flow: a failed stop is sent
    again, each attempt gated on leadership."""
    await commit(
        factory,
        machine("m1", "assigned", session_id="s1"),
        live_session("s1", "m1", expires_in=-5),
    )
    svc = machine_that_stops(fail_first=1)

    ended = await ttl_enforcer.run_once(make_pm(svc, factory), factory, is_leader=lambda: True)

    assert ended == ["s1"]
    assert svc.stop_machine.await_count == 2
    assert (await row(factory, "m1")).pool == states.COLD


async def test_the_enforcer_stops_retrying_once_it_no_longer_leads(factory, short_poll):
    await commit(
        factory,
        machine("m1", "assigned", session_id="s1"),
        live_session("s1", "m1", expires_in=-5),
    )
    svc = machine_that_stops(fail_first=100)
    leading = True
    failing = svc.stop_machine.side_effect

    async def fail_and_lose_the_lease(machine_id):
        nonlocal leading
        leading = False
        await failing(machine_id)

    svc.stop_machine.side_effect = fail_and_lose_the_lease

    await ttl_enforcer.run_once(make_pm(svc, factory), factory, is_leader=lambda: leading)

    svc.stop_machine.assert_awaited_once_with("m1")
    assert (await row(factory, "m1")).pool == states.STOPPING


async def test_the_enforcer_sends_every_machine_a_stop_when_stops_keep_failing(
    factory, short_poll, caplog
):
    """More expired sessions than STOP_CONCURRENCY, every stop failing: each
    machine still gets its stops (at most STOP_ATTEMPTS), soon, and none is
    reported taken over. A stop holding its slot for the whole limit would
    leave the later ones past their claim's send window."""
    n = ttl_enforcer.STOP_CONCURRENCY * 2 + 2
    await commit(
        factory,
        *(machine(f"m{i}", "assigned", session_id=f"s{i}") for i in range(n)),
        *(live_session(f"s{i}", f"m{i}", expires_in=-5) for i in range(n)),
    )
    svc = flow_service(state="started")
    svc.stop_machine.side_effect = RuntimeError("Fly 500")
    loop = asyncio.get_running_loop()
    began = loop.time()

    ended = await ttl_enforcer.run_once(make_pm(svc, factory), factory, is_leader=lambda: True)

    assert len(ended) == n
    # Three batches of fast failures: well inside one release limit.
    assert loop.time() - began < SHORT_RELEASE_LIMIT
    sent = [c.args[0] for c in svc.stop_machine.await_args_list]
    assert sorted(set(sent)) == sorted(f"m{i}" for i in range(n))
    assert all(sent.count(f"m{i}") == ttl_enforcer.STOP_ATTEMPTS for i in range(n))
    assert [(await row(factory, f"m{i}")).pool for i in range(n)] == [states.STOPPING] * n
    assert "taken over" not in caplog.text


async def test_a_failed_allocation_sends_one_stop_and_answers_quickly(
    factory, short_poll, monkeypatch
):
    """The uncordon fails every attempt and so does the stop: the clean-up
    sends one stop, not the release's retries, and the 502 comes at once."""
    monkeypatch.setattr(machine_flows, "UNCORDON_BACKOFF_SECONDS", 0.01)
    monkeypatch.setattr(settings, "browser_proxy_domain", "proxy.test")
    await commit(factory, machine("m_hot", "hot"))
    svc = flow_service(state="started")
    svc.uncordon.side_effect = RuntimeError("Fly 500")
    svc.stop_machine.side_effect = RuntimeError("Fly 500")
    loop = asyncio.get_running_loop()
    began = loop.time()

    with pytest.raises(pool_manager.AllocationFailed, match="stopping"):
        await make_pm(svc, factory).create_session(ttl=300)

    assert loop.time() - began < 1.0
    svc.stop_machine.assert_awaited_once_with("m_hot")
    assert (await row(factory, "m_hot")).pool == states.STOPPING


async def test_fly_reporting_the_machine_gone_between_attempts_ends_the_retries(
    factory, short_poll
):
    await assigned(factory)
    svc = flow_service()
    svc.stop_machine.side_effect = RuntimeError("Fly 500")
    svc.find_machine.side_effect = None
    svc.find_machine.return_value = None  # 404

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert (result.machine, result.stop_confirmed) == (machine_flows.STOPPING, False)
    svc.stop_machine.assert_awaited_once_with("m1")
    assert (await row(factory, "m1")).pool == states.STOPPING


async def test_a_machine_stopped_then_taken_over_counts_as_stop_confirmed(
    factory, short_poll
):
    """The poll saw Fly report stopped; phase 3 then found the row moved by
    another actor. The stop is confirmed, though the row is not cold."""
    await assigned(factory)
    svc = flow_service(state="stopped")

    async def taken_over_while_reading(machine_id):
        await set_pool(factory, machine_id, states.DESTROY_QUEUE)
        return {"id": machine_id, "state": "stopped"}

    svc.find_machine.side_effect = taken_over_while_reading

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert result.machine == machine_flows.STOPPED_TAKEN_OVER
    assert result.stop_confirmed is True
    assert (await row(factory, "m1")).pool == states.DESTROY_QUEUE


async def test_a_claim_too_old_for_the_cordon_is_not_reported_taken_over(
    factory, short_poll, monkeypatch
):
    await assigned(factory)
    svc = flow_service()
    monkeypatch.setattr(phases, "claim_window", AsyncMock(return_value=None))

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert result.machine == machine_flows.STOPPING
    assert svc.method_calls == []


async def test_a_recheck_that_runs_out_of_its_own_time_is_not_logged_as_the_limit(
    factory, short_poll, monkeypatch, caplog
):
    await assigned(factory)
    svc = flow_service(state="started")
    monkeypatch.setattr(phases, "FLY_PHASE_SECONDS", 0.05)
    original = phases.claim_time_left

    async def slow(*args):
        await asyncio.sleep(0.2)
        return await original(*args)

    monkeypatch.setattr(phases, "claim_time_left", slow)

    result = await make_pm(svc, factory).release_session("s1", "user_release")

    assert result.machine == machine_flows.STOPPING
    assert "re-check could not be made in time" in caplog.text
    assert "limit was reached" not in caplog.text
    svc.cordon.assert_not_called()


def test_the_pause_between_failed_stops_doubles_to_its_cap():
    assert [machine_flows.stop_retry_pause(n) for n in range(1, 7)] == [0.5, 1, 2, 4, 4, 4]


def test_stop_confirmed_follows_the_stop_outcome():
    assert machine_flows.stop_confirmed(machine_flows.COLD) is True
    assert machine_flows.stop_confirmed(machine_flows.UNCONFIRMED) is True
    assert machine_flows.stop_confirmed(machine_flows.STOPPED_TAKEN_OVER) is True
    assert machine_flows.stop_confirmed(machine_flows.STOPPING) is False
    assert machine_flows.stop_confirmed(machine_flows.TAKEN_OVER) is False
    assert machine_flows.stop_confirmed(None) is None


async def test_a_release_whose_machine_is_bound_to_another_session_sends_nothing(
    factory,
):
    await commit(
        factory,
        machine("m1", "assigned", session_id="s_other"),
        live_session("s_stale", "m1"),
        live_session("s_other", "m1"),
    )
    svc = flow_service()
    before = await row(factory, "m1")

    result = await make_pm(svc, factory).release_session("s_stale", "user_release")

    assert result.outcome == RELEASED and result.machine is None
    assert svc.method_calls == []
    assert await row(factory, "m1") == before
    assert (await session_row(factory, "s_stale")).status == "released"
    assert (await session_row(factory, "s_other")).status == "live"


# ---------------------------------------------------------------------------
# Expiry: resolve, extend, and the enforcer's expired_only
# ---------------------------------------------------------------------------


async def test_begin_release_with_expired_only_leaves_an_unexpired_session(factory):
    await assigned(factory, expires_in=600)
    svc = flow_service()

    start = await make_pm(svc, factory).begin_release("s1", "ttl_expired", expired_only=True)

    assert start.outcome == NOT_EXPIRED
    assert (await session_row(factory, "s1")).status == "live"
    assert (await row(factory, "m1")).pool == states.ASSIGNED
    assert await events(factory) == []


async def test_begin_release_with_expired_only_releases_an_expired_session(factory):
    await assigned(factory, expires_in=-5)
    svc = flow_service()

    start = await make_pm(svc, factory).begin_release("s1", "ttl_expired", expired_only=True)

    assert start.outcome == RELEASED
    assert start.claim == Claim("m1", states.STOPPING, 1)


async def test_the_enforcer_releases_only_expired_sessions(factory, short_poll):
    await commit(
        factory,
        machine("m_old", "assigned", session_id="s_old"),
        live_session("s_old", "m_old", expires_in=-5),
        machine("m_new", "assigned", session_id="s_new"),
        live_session("s_new", "m_new", expires_in=600),
    )
    svc = flow_service()

    ended = await ttl_enforcer.run_once(make_pm(svc, factory), factory)

    assert ended == ["s_old"]
    assert (await session_row(factory, "s_old")).release_reason == "ttl_expired"
    assert (await row(factory, "m_old")).pool == states.COLD
    assert (await session_row(factory, "s_new")).status == "live"
    assert (await row(factory, "m_new")).pool == states.ASSIGNED
    svc.stop_machine.assert_awaited_once_with("m_old")


async def test_one_failing_release_does_not_stop_the_enforcer_cycle(
    factory, short_poll, monkeypatch
):
    await commit(
        factory,
        machine("m1", "assigned", session_id="s1"),
        live_session("s1", "m1", expires_in=-10),
        machine("m2", "assigned", session_id="s2"),
        live_session("s2", "m2", expires_in=-5),
    )
    svc = flow_service()
    pm = make_pm(svc, factory)
    original = pm.begin_release

    async def flaky(session_id, reason, **kwargs):
        if session_id == "s1":
            raise RuntimeError("database hiccup")
        return await original(session_id, reason, **kwargs)

    monkeypatch.setattr(pm, "begin_release", flaky)

    ended = await ttl_enforcer.run_once(pm, factory)

    assert ended == ["s2"]


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

KEY = {"Authorization": "Bearer k"}
ADMIN = {"Authorization": "Bearer admin-secret"}


@pytest_asyncio.fixture
async def api(factory, monkeypatch, short_poll):
    async def override_get_db():
        async with factory() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    monkeypatch.setattr(settings, "api_keys", "k")
    monkeypatch.setattr(settings, "admin_token", "admin-secret")
    app.dependency_overrides[get_db] = override_get_db
    svc = flow_service()
    pm = make_pm(svc, factory)
    set_pool_manager(pm)
    set_services(svc, pm)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as http:
        http.svc = svc
        yield http
    app.dependency_overrides.clear()


async def test_delete_releases_synchronously_and_a_repeat_reports_already_ended(
    api, factory
):
    await assigned(factory)

    first = await api.delete("/sessions/s1", headers=KEY)
    again = await api.delete("/sessions/s1", headers=KEY)

    assert first.status_code == 200
    assert first.json() == {"status": "released", "stop_confirmed": True}
    # Already cold by the time it answered: the response waited for the stop.
    assert (await row(factory, "m1")).pool == states.COLD
    assert again.status_code == 200
    assert again.json() == {"status": "already_ended", "session_status": "released"}
    api.svc.stop_machine.assert_awaited_once_with("m1")


async def test_delete_reports_released_when_the_poll_bound_is_reached(api, factory):
    await assigned(factory)
    api.svc.find_machine.side_effect = None
    api.svc.find_machine.return_value = {"id": "m1", "state": "stopping"}

    response = await api.delete("/sessions/s1", headers=KEY)

    assert response.json() == {"status": "released", "stop_confirmed": False}
    assert (await row(factory, "m1")).pool == states.STOPPING


async def test_delete_whose_stop_keeps_failing_answers_within_the_limit_unconfirmed(
    api, factory
):
    await assigned(factory)
    api.svc.stop_machine.side_effect = RuntimeError("Fly 500")
    api.svc.find_machine.side_effect = None
    api.svc.find_machine.return_value = {"id": "m1", "state": "started"}
    loop = asyncio.get_running_loop()
    began = loop.time()

    response = await api.delete("/sessions/s1", headers=KEY)

    assert loop.time() - began < SHORT_RELEASE_LIMIT + 0.5
    assert response.status_code == 200
    assert response.json() == {"status": "released", "stop_confirmed": False}
    assert api.svc.stop_machine.await_count > 1
    assert (await row(factory, "m1")).pool == states.STOPPING


async def test_delete_of_a_session_whose_machine_moved_on_reports_no_stop(api, factory):
    await commit(
        factory,
        machine("m1", "assigned", session_id="s_other"),
        live_session("s1", "m1"),
        live_session("s_other", "m1", api_key="other"),
    )

    response = await api.delete("/sessions/s1", headers=KEY)

    assert response.json() == {"status": "released", "stop_confirmed": None}
    api.svc.stop_machine.assert_not_called()


async def test_admin_delete_releases_with_the_admin_reason(api, factory):
    await assigned(factory)

    response = await api.delete("/api/ui/sessions/s1", headers=ADMIN)

    assert response.json() == {"status": "released", "stop_confirmed": True}
    assert (await session_row(factory, "s1")).release_reason == "admin_release"


async def test_extend_of_an_expired_session_answers_400(api, factory):
    await assigned(factory, expires_in=-5)

    response = await api.patch(
        "/sessions/s1/extend", json={"extend_by": 300}, headers=KEY
    )

    assert response.status_code == 400
    assert "expired" in response.json()["detail"]
    assert (await session_row(factory, "s1")).ttl == 600


async def test_create_answers_503_while_the_pool_is_paused(api, factory):
    await commit(factory, PoolConfig(id=1, paused=True), machine("m_hot", "hot"))

    response = await api.post("/sessions", json={"ttl": 300}, headers=KEY)

    assert response.status_code == 503
    assert "paused" in response.json()["detail"]
    assert (await row(factory, "m_hot")).pool == states.HOT
    api.svc.start_machine.assert_not_called()


async def test_admin_create_answers_503_while_the_pool_is_paused(api, factory):
    await commit(factory, PoolConfig(id=1, paused=True), machine("m_hot", "hot"))

    response = await api.post("/api/ui/sessions/create", headers=ADMIN)

    assert response.status_code == 503


async def test_create_answers_503_when_no_machine_is_available(api):
    response = await api.post("/sessions", json={"ttl": 300}, headers=KEY)
    assert response.status_code == 503
    assert "No machines" in response.json()["detail"]


async def test_admin_start_answers_503_while_the_pool_is_paused(api, factory):
    await commit(factory, PoolConfig(id=1, paused=True), machine("m1", "cold"))

    response = await api.post("/api/ui/machines/m1/start", headers=ADMIN)

    assert response.status_code == 503
    assert (await row(factory, "m1")).pool == states.COLD
    api.svc.start_machine.assert_not_called()


async def test_admin_start_failure_answers_502_and_leaves_the_machine_starting(
    api, factory
):
    await commit(factory, machine("m1", "cold"))
    api.svc.start_machine.side_effect = RuntimeError("Fly refused")

    response = await api.post("/api/ui/machines/m1/start", headers=ADMIN)

    assert response.status_code == 502
    assert (await row(factory, "m1")).pool == states.STARTING


async def test_admin_stop_reports_taken_over(api, factory, monkeypatch):
    """The stop flow returning TAKEN_OVER is reported as such, not folded
    into ``stopping``."""
    await commit(factory, machine("m1", "hot"))

    async def cordon(machine_id):
        await set_pool(factory, machine_id, states.DESTROY_QUEUE)

    api.svc.cordon.side_effect = cordon

    response = await api.post("/api/ui/machines/m1/stop", headers=ADMIN)

    assert response.status_code == 200
    assert response.json() == {"status": "taken_over"}
    api.svc.stop_machine.assert_not_called()


async def test_admin_stop_reports_stopping_at_the_poll_bound(api, factory):
    await commit(factory, machine("m1", "hot"))
    api.svc.find_machine.side_effect = None
    api.svc.find_machine.return_value = {"id": "m1", "state": "stopping"}

    response = await api.post("/api/ui/machines/m1/stop", headers=ADMIN)

    assert response.json() == {"status": "stopping"}


# ---------------------------------------------------------------------------
# fly_phase is built on the one re-check
# ---------------------------------------------------------------------------


async def test_fly_phase_goes_through_the_one_claim_window(factory, monkeypatch):
    """Changing the re-check (claim_window) changes fly_phase too: with a
    claim that no longer holds it returns False and sends nothing."""
    await commit(factory, machine("m1", "stopping", generation=1, state_changed_at=ago(0)))
    monkeypatch.setattr(phases, "claim_window", AsyncMock(return_value=None))
    call = AsyncMock()

    assert await phases.fly_phase(factory, "m1", "stopping", 1, call) is False

    call.assert_not_called()


async def test_fly_phase_keeps_the_calls_own_error_type(factory):
    await commit(factory, machine("m1", "stopping", generation=1, state_changed_at=ago(0)))

    async def refused():
        raise ValueError("Fly said no")

    with pytest.raises(ValueError, match="Fly said no"):
        await phases.fly_phase(factory, "m1", "stopping", 1, refused)


async def test_fly_phase_raises_timeout_error_for_a_call_that_hangs(factory, monkeypatch):
    await commit(factory, machine("m1", "stopping", generation=1, state_changed_at=ago(0)))
    monkeypatch.setattr(phases, "FLY_PHASE_SECONDS", 0.3)

    async def hang():
        await asyncio.sleep(60)

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(phases.fly_phase(factory, "m1", "stopping", 1, hang), 5)


async def test_fly_phase_sends_when_the_claim_holds(factory):
    await commit(factory, machine("m1", "stopping", generation=1, state_changed_at=ago(0)))
    call = AsyncMock()

    assert await phases.fly_phase(factory, "m1", "stopping", 1, call) is True
    call.assert_awaited_once()


# ---------------------------------------------------------------------------
# Metadata is best effort when only its time budget runs out
# ---------------------------------------------------------------------------


async def test_a_metadata_write_refused_for_lack_of_time_still_answers_the_session(
    factory, monkeypatch
):
    """The claim still holds but its window has run out before the metadata:
    not a takeover, so the session is handed out (the metadata is best
    effort). A takeover would fail the allocation (pg tests)."""
    await commit(factory, machine("m1", "hot"))
    svc = flow_service()
    real = phases.claim_window
    seen = []

    async def window_gone_after_the_uncordon(session_factory, claim, limit, **kwargs):
        seen.append(1)
        if len(seen) == 1:
            return await real(session_factory, claim, limit, **kwargs)
        return None

    monkeypatch.setattr(phases, "claim_window", window_gone_after_the_uncordon)

    view = await make_pm(svc, factory).create_session(ttl=300, api_key="k")

    assert view["status"] == "live"
    svc.uncordon.assert_awaited_once()
    svc.set_metadata.assert_not_called()
    assert (await row(factory, "m1")).pool == states.ASSIGNED


# ---------------------------------------------------------------------------
# claim_status: holds, lost or unknown
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "stored, expected",
    [
        (dict(pool="assigned", generation=3), "holds"),
        (dict(pool="assigned", generation=3, state_changed_at=ago(600)), "holds"),
        (dict(pool="destroy_queue", generation=3), "lost"),
        (dict(pool="assigned", generation=4), "lost"),
        (None, "lost"),
    ],
    ids=["holds", "holds-however-old", "other-state", "other-generation", "no-row"],
)
async def test_claim_status_tells_held_from_lost(factory, stored, expected):
    if stored is not None:
        pool = stored.pop("pool")
        await commit(factory, machine("m1", pool, **stored))
        stored["pool"] = pool

    found = await phases.claim_status(factory, Claim("m1", states.ASSIGNED, 3))

    assert found == expected
    assert {phases.HOLDS, phases.LOST, phases.UNKNOWN} == {"holds", "lost", "unknown"}


@pytest.mark.parametrize("failures, expected", [(1, "holds"), (2, "unknown"), (5, "unknown")])
async def test_claim_status_tries_twice_and_never_calls_an_unreadable_claim_lost(
    factory, monkeypatch, failures, expected
):
    await commit(factory, machine("m1", "assigned", generation=3))
    real = phases.read_machine_state
    reads = []

    async def flaky(db, machine_id):
        reads.append(1)
        if len(reads) <= failures:
            raise RuntimeError("connection reset")
        return await real(db, machine_id)

    monkeypatch.setattr(phases, "read_machine_state", flaky)

    found = await phases.claim_status(factory, Claim("m1", states.ASSIGNED, 3))

    assert found == expected
    assert len(reads) == 2


async def test_claim_status_gives_up_on_a_read_that_hangs(factory, monkeypatch):
    """The application's own deadline, whatever the database does."""
    monkeypatch.setattr(phases, "CLAIM_READ_SECONDS", 0.2)

    async def hang(db, machine_id):
        await asyncio.sleep(60)

    monkeypatch.setattr(phases, "read_machine_state", hang)

    found = await asyncio.wait_for(
        phases.claim_status(factory, Claim("m1", states.ASSIGNED, 3)), 5
    )

    assert found == phases.UNKNOWN


def refuse_from(monkeypatch, first_refused: int):
    """Make claim_window refuse from its ``first_refused``-th call on, and the
    claim unreadable."""
    real = phases.claim_window
    seen = []

    async def window(session_factory, claim, limit, **kwargs):
        seen.append(1)
        if len(seen) >= first_refused:
            return None
        return await real(session_factory, claim, limit, **kwargs)

    async def unreadable(db, machine_id):
        raise RuntimeError("connection reset")

    monkeypatch.setattr(phases, "claim_window", window)
    monkeypatch.setattr(phases, "read_machine_state", unreadable)


async def test_a_refused_metadata_recheck_with_an_unreadable_claim_still_answers_the_session(
    factory, monkeypatch
):
    await commit(factory, machine("m1", "hot"))
    refuse_from(monkeypatch, 2)
    svc = flow_service()

    view = await make_pm(svc, factory).create_session(ttl=300, api_key="k")

    assert view["status"] == "live"
    svc.uncordon.assert_awaited_once()
    svc.set_metadata.assert_not_called()
    svc.stop_machine.assert_not_called()
    assert (await row(factory, "m1")).pool == states.ASSIGNED


async def test_a_refused_uncordon_recheck_with_an_unreadable_claim_fails_the_allocation(
    factory, monkeypatch
):
    """Before the uncordon nothing was sent, so the machine is not routable."""
    from app.services.pool_manager import AllocationFailed

    await commit(factory, machine("m1", "hot"))
    refuse_from(monkeypatch, 1)
    svc = flow_service()

    with pytest.raises(AllocationFailed, match="could not be made routable"):
        await make_pm(svc, factory).create_session(ttl=300, api_key="k")

    svc.uncordon.assert_not_called()


# ---------------------------------------------------------------------------
# A takeover the re-check itself read is never downgraded to "unknown"
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "stored, lost",
    [
        (("assigned", 3), False),  # the claim holds
        (("assigned", 4), True),  # another generation
        (("stopping", 3), True),  # another state
        (None, True),  # no row
    ],
    ids=["holds", "other-generation", "other-state", "no-row"],
)
async def test_a_recheck_that_reads_a_claim_lost_remembers_it(factory, stored, lost):
    claim = Claim("m1", states.ASSIGNED, 3)
    if stored is not None:
        pool, generation = stored
        await commit(
            factory, machine("m1", pool, generation=generation, state_changed_at=ago(0))
        )
    assert phases.seen_lost(claim) is False

    left = await phases.claim_time_left(factory, "m1", states.ASSIGNED, 3)

    assert (left is None) is lost
    assert phases.seen_lost(claim) is lost
    # Evidence about one claim says nothing about another.
    assert phases.seen_lost(Claim("m2", states.ASSIGNED, 3)) is False


async def test_a_claim_out_of_time_is_not_remembered_as_lost(factory):
    await commit(
        factory,
        machine("m1", "assigned", generation=3, state_changed_at=ago(phases.DEADLINE_SECONDS + 5)),
    )

    assert await phases.claim_time_left(factory, "m1", states.ASSIGNED, 3) is None
    assert phases.seen_lost(Claim("m1", states.ASSIGNED, 3)) is False


async def test_remembered_takeovers_are_bounded(factory):
    for generation in range(phases._SEEN_LOST_KEPT + 5):
        await phases.claim_time_left(factory, "gone", states.ASSIGNED, generation)

    assert len(phases._seen_lost.get()) == phases._SEEN_LOST_KEPT
    newest = phases._SEEN_LOST_KEPT + 4
    assert phases.seen_lost(Claim("gone", states.ASSIGNED, newest)) is True


@pytest.mark.parametrize("taken_over_before", ["first-metadata-write", "uncordon"])
async def test_a_takeover_the_recheck_saw_fails_the_allocation_even_if_no_later_read_works(
    factory, monkeypatch, taken_over_before
):
    """The re-check before a Fly call reads the row and finds another
    generation: the machine was released and given to someone else. Every
    diagnostic read after that fails. The allocation must still fail as taken
    over; "could not read" must not hide what the re-check already read."""
    from app.services.pool_manager import AllocationFailed

    await commit(factory, machine("m1", "hot"))
    svc = flow_service()

    async def take_over():
        async with factory() as db:
            await db.execute(
                update(Machine)
                .where(Machine.id == "m1")
                .values(generation=Machine.generation + 2, session_id="s_other")
            )
            await db.commit()

    if taken_over_before == "first-metadata-write":

        async def uncordon_then_taken_over(machine_id):
            await take_over()

        svc.uncordon = AsyncMock(side_effect=uncordon_then_taken_over)
    else:
        real_window = phases.claim_window

        async def taken_over_then_checked(session_factory, claim, limit, **kwargs):
            await take_over()
            return await real_window(session_factory, claim, limit, **kwargs)

        monkeypatch.setattr(phases, "claim_window", taken_over_then_checked)

    async def unreadable(db, machine_id):
        raise RuntimeError("canceling statement due to statement timeout")

    monkeypatch.setattr(phases, "read_machine_state", unreadable)

    with pytest.raises(AllocationFailed, match="taken over"):
        await make_pm(svc, factory).create_session(ttl=300, api_key="k")

    svc.set_metadata.assert_not_called()
    svc.stop_machine.assert_not_called()
    after = await row(factory, "m1")
    assert (after.pool, after.session_id) == (states.ASSIGNED, "s_other")


# ---------------------------------------------------------------------------
# What a read showed survives a failure to end its transaction
# ---------------------------------------------------------------------------


def rollback_fails(factory):
    """A session factory whose sessions run their statements, then fail to
    roll back: the connection dropped after the answer came back."""

    def broken():
        session = factory()

        async def dropped():
            raise RuntimeError("connection was closed in the middle of operation")

        session.rollback = dropped
        return session

    return broken


async def test_a_takeover_is_remembered_even_if_the_rechecks_rollback_fails(factory):
    await commit(factory, machine("m1", "assigned", generation=5, state_changed_at=ago(0)))
    claim = Claim("m1", states.ASSIGNED, 1)

    with pytest.raises(RuntimeError, match="connection was closed"):
        await phases.claim_time_left(rollback_fails(factory), "m1", states.ASSIGNED, 1)

    assert phases.seen_lost(claim) is True


async def test_a_holding_claim_is_not_remembered_as_lost_when_the_rollback_fails(factory):
    await commit(factory, machine("m1", "assigned", generation=1, state_changed_at=ago(0)))

    with pytest.raises(RuntimeError, match="connection was closed"):
        await phases.claim_time_left(rollback_fails(factory), "m1", states.ASSIGNED, 1)

    assert phases.seen_lost(Claim("m1", states.ASSIGNED, 1)) is False


@pytest.mark.parametrize(
    "stored_generation, expected", [(1, "holds"), (5, "lost")], ids=["holds", "lost"]
)
async def test_claim_status_keeps_its_answer_when_the_rollback_fails(
    factory, stored_generation, expected
):
    await commit(
        factory,
        machine("m1", "assigned", generation=stored_generation, state_changed_at=ago(0)),
    )
    broken = rollback_fails(factory)
    opened = []

    def counting():
        opened.append(1)
        return broken()

    found = await phases.claim_status(counting, Claim("m1", states.ASSIGNED, 1))

    assert found == expected
    assert len(opened) == 1  # the answer was in hand: no second attempt


@pytest.mark.parametrize("taken_over_before", ["first-metadata-write", "uncordon"])
async def test_a_takeover_read_by_a_recheck_that_then_fails_still_fails_the_allocation(
    factory, monkeypatch, taken_over_before
):
    """The re-check reads the replacement's generation and then cannot end
    its transaction, so it raises instead of returning. The allocation must
    still fail as taken over, not be handed out as "could not re-check"."""
    from app.services.pool_manager import AllocationFailed

    await commit(factory, machine("m1", "hot"))
    svc = flow_service()
    taken = []

    async def take_over():
        async with factory() as db:
            await db.execute(
                update(Machine)
                .where(Machine.id == "m1")
                .values(generation=Machine.generation + 2, session_id="s_other")
            )
            await db.commit()
        taken.append(1)

    real = phases.claim_time_left

    async def recheck(session_factory, machine_id, state, generation):
        if taken_over_before == "uncordon" and not taken:
            await take_over()
        if taken:
            session_factory = rollback_fails(session_factory)
        return await real(session_factory, machine_id, state, generation)

    monkeypatch.setattr(phases, "claim_time_left", recheck)
    if taken_over_before == "first-metadata-write":

        async def uncordon_then_taken_over(machine_id):
            await take_over()

        svc.uncordon = AsyncMock(side_effect=uncordon_then_taken_over)

    with pytest.raises(AllocationFailed, match="taken over"):
        await make_pm(svc, factory).create_session(ttl=300, api_key="k")

    svc.set_metadata.assert_not_called()
    svc.stop_machine.assert_not_called()
    after = await row(factory, "m1")
    assert (after.pool, after.session_id) == (states.ASSIGNED, "s_other")


# ---------------------------------------------------------------------------
# A phase 3 whose outcome is not known
# ---------------------------------------------------------------------------


async def test_a_database_error_in_phase_three_of_a_release_is_unconfirmed(
    factory, short_poll, monkeypatch
):
    await assigned(factory)

    async def broken(*args):
        raise RuntimeError("commit failed")

    monkeypatch.setattr(machine_flows, "_mark_cold", broken)

    result = await make_pm(flow_service(), factory).release_session("s1", "user_release")

    assert (result.outcome, result.machine) == (RELEASED, machine_flows.UNCONFIRMED)


async def test_admin_stop_reports_unconfirmed(api, factory, monkeypatch):
    await commit(factory, machine("m1", "hot"))

    async def broken(*args):
        raise RuntimeError("commit failed")

    monkeypatch.setattr(machine_flows, "_mark_cold", broken)

    response = await api.post("/api/ui/machines/m1/stop", headers=ADMIN)

    assert response.status_code == 200
    assert response.json() == {"status": "unconfirmed"}
