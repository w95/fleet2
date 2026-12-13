"""The dead watcher's readiness looks at assigned machines: a browser that
stops answering (a hung Chromium, Steel's /v1/health still passing) ends its
session as lost after three not-ready answers at least 30 seconds apart, and
nothing else does.

The answers are timed on a fake clock: no test waits in real time for the
spacing. The transaction against real Postgres is in
tests/pg/test_assigned_probe.py.
"""

import asyncio
import logging
import time
from datetime import datetime
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from sqlalchemy import update

from app.config import settings
from app.services import machine_service
from app.db.models import Machine, Session
from app.services.machine_service import ReadinessUnknown
from app.workers import dead_watcher
from app.workers.dead_watcher import (
    NOT_READY_LOOKS,
    NOT_READY_SPAN_SECONDS,
    NOT_READY_STALE_SECONDS,
    NotReadyStreaks,
    run_once,
)
from app.workers.phases import NotLeader
from tests.leader_support import FakeClock, Switch, run_cycles
from tests.worker_support import (
    commit,
    events,
    file_engine,
    fly,
    fly_service,
    machine,
    row,
    session,
    session_row,
    sessions_for,
    transitions,
)

# One pass every 15 seconds plus the pass's own time, a hung look included.
PASS = 18
UNKNOWN = ReadinessUnknown("exec on machine m1 answered 500")


def test_the_numbers():
    assert (NOT_READY_LOOKS, NOT_READY_SPAN_SECONDS, NOT_READY_STALE_SECONDS) == (3, 30, 120)
    assert dead_watcher.ASSIGNED_PROBE_CONCURRENCY == 5
    assert dead_watcher.ASSIGNED_LOOK_SECONDS == 15
    assert dead_watcher.ASSIGNED_PROBE_STEP_SECONDS == 30
    # Two rounds of looks at their bound fit in the step; two passes whose
    # steps ran to their bound fit inside the stale limit.
    assert dead_watcher.ASSIGNED_PROBE_STEP_SECONDS >= 2 * dead_watcher.ASSIGNED_LOOK_SECONDS
    assert NOT_READY_STALE_SECONDS > 2 * (
        dead_watcher.INTERVAL_SECONDS + dead_watcher.ASSIGNED_PROBE_STEP_SECONDS
    )
    # Two passes apart is past the span: the third look of a hang decides.
    assert 2 * dead_watcher.INTERVAL_SECONDS >= NOT_READY_SPAN_SECONDS
    # The look's bound is above the exec's own timeout and its HTTP call.
    assert dead_watcher.ASSIGNED_LOOK_SECONDS >= machine_service.ASSIGNED_EXEC_HTTP_SECONDS
    assert machine_service.ASSIGNED_EXEC_HTTP_SECONDS > machine_service.ASSIGNED_EXEC_TIMEOUT_SECONDS
    assert settings.assigned_probe_enabled is True
    for code in machine_service.PROBE_NOT_READY_EXITS:
        assert f"process.exit({code})" in machine_service.ASSIGNED_PROBE_SCRIPT


@pytest_asyncio.fixture
async def factory(tmp_path):
    engine = await file_engine(tmp_path / "assigned.db")
    yield sessions_for(engine)
    await engine.dispose()


@pytest.fixture
def clock():
    return FakeClock()


async def _assigned(factory, machine_id="m1", session_id="s1", generation=4):
    await commit(
        factory,
        machine(machine_id, "assigned", session_id=session_id, generation=generation),
        session(session_id, machine_id),
    )


def _svc(*answers, machines=("m1",)):
    """Fly lists ``machines`` started and healthy; the readiness probe gives
    ``answers`` in turn (True ready, False not ready, an exception raised)."""
    svc = fly_service([fly(m, "started") for m in machines])
    svc.assigned_browser_ready = AsyncMock(side_effect=list(answers))
    return svc


async def _passes(svc, factory, streaks, clock, n, gap=PASS):
    """``n`` passes, ``gap`` seconds apart on the fake clock."""
    for i in range(n):
        if i:
            clock.advance(gap)
        await run_once(svc, factory, streaks=streaks)


async def _ended(factory, machine_id="m1", session_id="s1") -> bool:
    return (await session_row(factory, session_id)).status != "live"


# ---------------------------------------------------------------------------
# The threshold
# ---------------------------------------------------------------------------


async def test_three_not_ready_looks_30s_apart_end_the_session(factory, clock, caplog):
    await _assigned(factory)
    svc = _svc(False, False, False)
    streaks = NotReadyStreaks(clock)

    with caplog.at_level(logging.WARNING):
        await _passes(svc, factory, streaks, clock, 3)

    assert svc.assigned_browser_ready.await_count == 3
    s = await session_row(factory, "s1")
    assert (s.status, s.release_reason) == ("lost", "browser_not_ready")
    m = await row(factory, "m1")
    assert (m.pool, m.session_id) == ("destroy_queue", None)
    assert await transitions(factory, "m1") == [("assigned", "destroy_queue", "assigned_not_ready")]
    assert ("session_lost", "m1", "s1") in await events(factory)
    assert ("machine_unhealthy", "m1", None) in await events(factory)
    line = [r for r in caplog.records if "has not answered" in r.getMessage()]
    assert len(line) == 1 and line[0].levelno == logging.WARNING
    assert "m1" in line[0].getMessage() and "s1" in line[0].getMessage()
    assert f"{2 * PASS}s" in line[0].getMessage()


async def test_two_not_ready_looks_do_not(factory, clock):
    await _assigned(factory)
    svc = _svc(False, False)
    streaks = NotReadyStreaks(clock)

    await _passes(svc, factory, streaks, clock, 2, gap=40)

    assert not await _ended(factory)
    assert (await row(factory, "m1")).pool == "assigned"
    assert await transitions(factory, "m1") == []


async def test_three_looks_within_30s_wait_until_the_span_has_passed(factory, clock):
    await _assigned(factory)
    svc = _svc(False, False, False, False)
    streaks = NotReadyStreaks(clock)

    await _passes(svc, factory, streaks, clock, 3, gap=14)  # 28s from first to third
    assert not await _ended(factory)

    clock.advance(2)  # the fourth at exactly 30s
    await run_once(svc, factory, streaks=streaks)
    assert await _ended(factory)
    assert (await row(factory, "m1")).pool == "destroy_queue"


async def test_a_ready_answer_clears_the_streak(factory, clock):
    await _assigned(factory)
    svc = _svc(False, False, True, False, False)
    streaks = NotReadyStreaks(clock)

    await _passes(svc, factory, streaks, clock, 5)

    assert not await _ended(factory)
    assert streaks.count(("m1", 4, "s1")) == 2


@pytest.mark.parametrize(
    "unknown",
    [UNKNOWN, ReadinessUnknown("429"), RuntimeError("connection reset"), asyncio.TimeoutError()],
    ids=["500", "429", "transport", "timeout"],
)
async def test_an_unknown_answer_neither_counts_nor_clears(factory, clock, unknown):
    await _assigned(factory)
    # Not ready, unknown, not ready: two counted, the streak kept.
    svc = _svc(False, unknown, False, unknown, unknown)
    streaks = NotReadyStreaks(clock)

    await _passes(svc, factory, streaks, clock, 5)
    assert not await _ended(factory)
    assert streaks.count(("m1", 4, "s1")) == 2

    # The third not-ready answer ends it: the unknown ones did not clear.
    svc.assigned_browser_ready.side_effect = [False]
    clock.advance(5)  # the latest not-ready answer is 41s old: not stale
    await run_once(svc, factory, streaks=streaks)
    assert await _ended(factory)


async def test_unknown_answers_alone_never_end_a_session(factory, clock):
    await _assigned(factory)
    svc = _svc(*([UNKNOWN] * 10))
    streaks = NotReadyStreaks(clock)

    await _passes(svc, factory, streaks, clock, 10)

    assert not await _ended(factory)
    assert (await row(factory, "m1")).pool == "assigned"


async def test_a_look_that_outruns_its_bound_is_unknown(factory, clock, monkeypatch):
    monkeypatch.setattr(dead_watcher, "ASSIGNED_LOOK_SECONDS", 0.05)
    await _assigned(factory)

    async def slow(machine_id):
        await asyncio.sleep(1)
        return False

    svc = _svc()
    svc.assigned_browser_ready = AsyncMock(side_effect=slow)
    streaks = NotReadyStreaks(clock)

    await _passes(svc, factory, streaks, clock, 4)

    assert svc.assigned_browser_ready.await_count == 4
    assert streaks.count(("m1", 4, "s1")) == 0
    assert not await _ended(factory)


async def test_a_stale_streak_is_discarded(factory, clock):
    await _assigned(factory)
    svc = _svc(False, False, False)
    streaks = NotReadyStreaks(clock)

    await _passes(svc, factory, streaks, clock, 2, gap=20)
    clock.advance(NOT_READY_STALE_SECONDS + 1)  # missed looks: the streak goes stale
    await run_once(svc, factory, streaks=streaks)

    assert not await _ended(factory)
    assert streaks.count(("m1", 4, "s1")) == 1


async def test_a_stale_streak_is_dropped_at_the_next_pass_even_without_a_look(factory, clock):
    await _assigned(factory)
    svc = _svc(False, UNKNOWN)
    streaks = NotReadyStreaks(clock)

    await run_once(svc, factory, streaks=streaks)
    clock.advance(NOT_READY_STALE_SECONDS + 1)
    await run_once(svc, factory, streaks=streaks)

    assert streaks.count(("m1", 4, "s1")) == 0


async def test_a_new_session_on_the_same_machine_starts_from_zero(factory, clock):
    await _assigned(factory)
    svc = _svc(False, False, False, False)
    streaks = NotReadyStreaks(clock)
    await _passes(svc, factory, streaks, clock, 2)

    # Released and assigned again: new generation, new session.
    async with factory() as db:
        await db.execute(update(Session).where(Session.id == "s1").values(status="released"))
        await db.execute(
            update(Machine).where(Machine.id == "m1").values(generation=6, session_id="s2")
        )
        db.add(session("s2", "m1"))
        await db.commit()

    clock.advance(PASS)
    await run_once(svc, factory, streaks=streaks)
    assert not await _ended(factory, session_id="s2")
    assert streaks.count(("m1", 4, "s1")) == 0
    assert streaks.count(("m1", 6, "s2")) == 1

    await _passes(svc, factory, streaks, clock, 1)
    clock.advance(PASS)
    await run_once(svc, factory, streaks=streaks)
    assert not await _ended(factory, session_id="s2")
    assert streaks.count(("m1", 6, "s2")) == 2


# ---------------------------------------------------------------------------
# The guard
# ---------------------------------------------------------------------------


def _after_third_look(factory, change):
    """A probe that answers not ready, and on its third call runs ``change``
    (a write) before answering: the machine moves on between the last look
    and the action."""
    calls = 0

    async def probe(machine_id):
        nonlocal calls
        calls += 1
        if calls == 3:
            async with factory() as db:
                await change(db)
                await db.commit()
        return False

    return probe


async def _released(db):
    await db.execute(update(Session).where(Session.id == "s1").values(status="released"))
    await db.execute(
        update(Machine)
        .where(Machine.id == "m1")
        .values(pool="stopping", generation=5, session_id=None)
    )


async def _reassigned(db):
    await _released(db)
    await db.execute(
        update(Machine)
        .where(Machine.id == "m1")
        .values(pool="assigned", generation=6, session_id="s2")
    )
    db.add(session("s2", "m1"))


@pytest.mark.parametrize("change", [_released, _reassigned], ids=["released", "reassigned"])
async def test_a_machine_that_moved_on_before_the_action_is_left_alone(factory, clock, change):
    await _assigned(factory)
    svc = _svc()
    svc.assigned_browser_ready = AsyncMock(side_effect=_after_third_look(factory, change))
    streaks = NotReadyStreaks(clock)

    await _passes(svc, factory, streaks, clock, 3)

    m = await row(factory, "m1")
    assert m.pool == ("stopping" if change is _released else "assigned")
    s1 = await session_row(factory, "s1")
    assert (s1.status, s1.release_reason) == ("released", None)
    if change is _reassigned:
        assert (await session_row(factory, "s2")).status == "live"
        assert m.session_id == "s2"
    assert await transitions(factory, "m1") == []
    assert [e for e in await events(factory) if e[0] in ("session_lost", "machine_unhealthy")] == []

    # The streak is dropped with the assignment it was counted under.
    clock.advance(PASS)
    svc.assigned_browser_ready = AsyncMock(return_value=True)
    await run_once(svc, factory, streaks=streaks)
    assert streaks.count(("m1", 4, "s1")) == 0


# ---------------------------------------------------------------------------
# Which machines
# ---------------------------------------------------------------------------


async def test_the_kill_switch_makes_no_exec_call(factory, clock, monkeypatch):
    monkeypatch.setattr(settings, "assigned_probe_enabled", False)
    await _assigned(factory)
    svc = _svc(False, False, False, False)
    streaks = NotReadyStreaks(clock)

    await _passes(svc, factory, streaks, clock, 4)

    svc.assigned_browser_ready.assert_not_called()
    assert not await _ended(factory)


@pytest.mark.parametrize("seen", ["created", "replacing", "starting"])
async def test_a_machine_fly_does_not_list_started_is_not_probed(factory, seen):
    await _assigned(factory)
    svc = fly_service([fly("m1", seen)])

    await run_once(svc, factory)

    svc.assigned_browser_ready.assert_not_called()
    assert (await row(factory, "m1")).pool == "assigned"


async def test_a_machine_missing_from_the_list_is_not_probed(factory):
    await _assigned(factory)
    # Missing from the list; the read by ID finds it started (a stale list).
    svc = fly_service([], actual=[fly("m1", "started")])

    await run_once(svc, factory)

    svc.assigned_browser_ready.assert_not_called()
    assert (await row(factory, "m1")).pool == "assigned"


@pytest.mark.parametrize(
    "entry, to_state",
    [
        (fly("m1", "started", critical=True, started_ago=600), "destroy_queue"),
        (fly("m1", "stopped"), "cold"),
    ],
    ids=["critical", "stopped"],
)
async def test_a_machine_this_pass_repaired_is_not_probed(factory, entry, to_state):
    await _assigned(factory)
    svc = fly_service([entry], actual=[entry])

    await run_once(svc, factory)

    svc.assigned_browser_ready.assert_not_called()
    assert (await row(factory, "m1")).pool == to_state


async def test_hot_and_starting_machines_are_not_probed_here(factory):
    await commit(
        factory,
        machine("h1", "hot"),
        machine("st1", "starting", state_changed_at=datetime.utcnow()),
    )
    svc = fly_service([fly("h1", "started"), fly("st1", "started")])

    await run_once(svc, factory)

    svc.assigned_browser_ready.assert_not_called()


async def test_a_failed_list_probes_nothing(factory):
    await _assigned(factory)
    svc = _svc(False)
    svc.list_machines = AsyncMock(side_effect=RuntimeError("Fly is down"))

    await run_once(svc, factory)

    svc.assigned_browser_ready.assert_not_called()


# ---------------------------------------------------------------------------
# Bounds
# ---------------------------------------------------------------------------


async def test_at_most_five_looks_run_at_once(factory):
    ids = [f"m{i}" for i in range(12)]
    for i, m in enumerate(ids):
        await _assigned(factory, m, f"s{i}")
    in_flight = 0
    most = 0

    async def probe(machine_id):
        nonlocal in_flight, most
        in_flight += 1
        most = max(most, in_flight)
        await asyncio.sleep(0.02)
        in_flight -= 1
        return True

    svc = fly_service([fly(m, "started") for m in ids])
    svc.assigned_browser_ready = AsyncMock(side_effect=probe)

    await run_once(svc, factory)

    assert svc.assigned_browser_ready.await_count == 12
    assert most == 5


async def test_the_step_is_bounded_and_the_machines_not_reached_go_first_next(
    factory, clock, monkeypatch
):
    monkeypatch.setattr(dead_watcher, "ASSIGNED_PROBE_STEP_SECONDS", 0.3)
    ids = [f"m{i}" for i in range(7)]
    for i, m in enumerate(ids):
        await _assigned(factory, m, f"s{i}")
    hang = True

    async def probe(machine_id):
        if hang:
            await asyncio.sleep(30)
        return False

    svc = fly_service([fly(m, "started") for m in ids])
    svc.assigned_browser_ready = AsyncMock(side_effect=probe)
    streaks = NotReadyStreaks(clock)

    began = time.monotonic()
    await asyncio.wait_for(run_once(svc, factory, streaks=streaks), 5)
    assert time.monotonic() - began < 2
    first = [c.args[0] for c in svc.assigned_browser_ready.await_args_list]
    assert len(first) == 5  # five at once; the other two never reached
    # Cut off: unknown, nothing counted.
    assert all(streaks.count((m, 4, f"s{i}")) == 0 for i, m in enumerate(ids))

    hang = False
    clock.advance(PASS)
    await run_once(svc, factory, streaks=streaks)
    second = [c.args[0] for c in svc.assigned_browser_ready.await_args_list][5:]
    assert set(second[:2]) == set(ids) - set(first)
    assert len(second) == 7


# ---------------------------------------------------------------------------
# Leadership
# ---------------------------------------------------------------------------


async def test_not_leader_before_the_exec_propagates_and_sends_nothing(factory):
    await _assigned(factory)
    svc = _svc(False)
    switch = Switch()

    async def list_then_lose():
        switch.lose()
        return [fly("m1", "started")]

    svc.list_machines = AsyncMock(side_effect=list_then_lose)

    with pytest.raises(NotLeader):
        await run_once(svc, factory, is_leader=switch)

    svc.assigned_browser_ready.assert_not_called()
    assert (await row(factory, "m1")).pool == "assigned"


async def test_not_leader_before_the_action_writes_nothing(factory, clock):
    await _assigned(factory)
    svc = _svc(False, False, False)
    streaks = NotReadyStreaks(clock)
    switch = Switch()
    await _passes(svc, factory, streaks, clock, 2)

    async def third(machine_id):
        switch.lose()  # just after the exec was sent
        return False

    svc.assigned_browser_ready = AsyncMock(side_effect=third)
    clock.advance(PASS)
    with pytest.raises(NotLeader):
        await run_once(svc, factory, is_leader=switch, streaks=streaks)

    assert not await _ended(factory)
    assert (await row(factory, "m1")).pool == "assigned"


class _Lease:
    """A ``Leadership`` whose checks are bound to an epoch, as
    ``LeaderLease``'s are."""

    def __init__(self) -> None:
        self.leading = True
        self.epoch = 0

    def begin_cycle(self):
        if not self.leading:
            return None
        epoch = self.epoch

        def check() -> bool:
            return self.leading and self.epoch == epoch

        return check


async def _loop_passes(factory, monkeypatch, clock, lease, svc, between):
    """Run ``dead_watcher_loop`` for ``len(between) + 1`` passes;
    ``between[i]()`` runs after pass ``i``, and the clock moves a pass."""
    monkeypatch.setattr(dead_watcher, "NotReadyStreaks", lambda: NotReadyStreaks(clock))
    steps = list(between)

    def on_sleep():
        clock.advance(PASS)
        steps.pop(0)()

    await run_cycles(
        monkeypatch,
        dead_watcher,
        dead_watcher.dead_watcher_loop(svc, factory, leadership=lease),
        cycles=len(between) + 1,
        on_sleep=on_sleep,
    )


def _nothing():
    pass


async def test_the_loop_keeps_its_counts_across_passes(factory, monkeypatch, clock):
    await _assigned(factory)
    svc = _svc(False, False, False)

    await _loop_passes(factory, monkeypatch, clock, _Lease(), svc, [_nothing, _nothing])

    assert await _ended(factory)


async def test_a_pass_not_leading_resets_the_counts(factory, monkeypatch, clock):
    await _assigned(factory)
    svc = _svc(False, False, False, False)
    lease = _Lease()

    def lose():
        lease.leading = False

    def regain():
        lease.leading = True
        lease.epoch += 1

    # Not ready twice, a cycle not leading, then not ready twice more.
    await _loop_passes(
        factory, monkeypatch, clock, lease, svc, [_nothing, lose, regain, _nothing]
    )

    assert svc.assigned_browser_ready.await_count == 4
    assert not await _ended(factory)


async def test_a_lapse_between_passes_resets_the_counts(factory, monkeypatch, clock):
    """Leadership lost and regained between two passes: every
    ``begin_cycle`` leads, but the epoch moved."""
    await _assigned(factory)
    svc = _svc(False, False, False)
    lease = _Lease()

    def lapse():
        lease.epoch += 1

    await _loop_passes(factory, monkeypatch, clock, lease, svc, [_nothing, lapse])

    assert svc.assigned_browser_ready.await_count == 3
    assert not await _ended(factory)


async def test_after_a_pass_stopped_by_not_leader_the_lapse_check_resets_the_counts(
    factory, monkeypatch, clock
):
    """The third look reaches the threshold just as leadership is lost, so
    the action raises ``NotLeader``. Leadership is back (a new epoch) before
    the next cycle begins, so ``begin_cycle`` leads again: only the check of
    the stopped pass, failing for good, tells the loop to drop the counts.
    Without that, the fourth look would end the session."""
    await _assigned(factory)
    lease = _Lease()
    answers = iter([False, False, "lose", False, False])

    async def probe(machine_id):
        answer = next(answers)
        if answer == "lose":
            lease.leading = False
            return False
        return answer

    svc = _svc()
    svc.assigned_browser_ready = AsyncMock(side_effect=probe)

    def regain():
        lease.leading = True
        lease.epoch += 1

    await _loop_passes(
        factory, monkeypatch, clock, lease, svc, [_nothing, _nothing, regain, _nothing]
    )

    assert not await _ended(factory)


# ---------------------------------------------------------------------------
# NotReadyStreaks on its own
# ---------------------------------------------------------------------------


def test_streaks_threshold_on_the_clock(clock):
    streaks = NotReadyStreaks(clock)
    key = ("m1", 1, "s1")
    assert streaks.record(key, False) is None
    clock.advance(15)
    assert streaks.record(key, False) is None
    clock.advance(14.9)
    assert streaks.record(key, False) is None  # three, 29.9s apart
    clock.advance(0.1)
    assert streaks.record(key, False) == pytest.approx(30)


def test_streaks_a_stale_streak_starts_again(clock):
    streaks = NotReadyStreaks(clock)
    key = ("m1", 1, "s1")
    streaks.record(key, False)
    clock.advance(20)
    streaks.record(key, False)
    clock.advance(NOT_READY_STALE_SECONDS + 0.1)
    assert streaks.record(key, False) is None
    assert streaks.count(key) == 1


def test_streaks_keep_drops_other_assignments(clock):
    streaks = NotReadyStreaks(clock)
    streaks.record(("m1", 1, "s1"), False)
    streaks.record(("m2", 1, "s2"), False)
    streaks.keep({("m2", 1, "s2")})
    assert streaks.count(("m1", 1, "s1")) == 0
    assert streaks.count(("m2", 1, "s2")) == 1


# ---------------------------------------------------------------------------
# The slower probe, through the real MachineService
# ---------------------------------------------------------------------------


def _real_svc(exec_answer, seen=None):
    """A real MachineService on a mocked HTTP transport: Fly lists m1
    started; every exec answers ``exec_answer`` (status, json)."""
    import httpx

    from app.services.machine_service import MachineService

    def handler(request):
        if seen is not None:
            seen.append(request)
        if request.url.path.endswith("/exec"):
            status, body = exec_answer
            return httpx.Response(status, json=body)
        if request.url.path.endswith("/machines"):
            return httpx.Response(200, json=[fly("m1", "started")])
        return httpx.Response(404, json={"error": "not found"})

    svc = MachineService(http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    svc._base_url = "http://_api.internal:4280/v1"
    svc._app = "fleet-browsers"
    svc._token = "test-token"
    return svc


DEADLINE_408 = (408, {"error": "deadline_exceeded: context deadline exceeded"})
TIMEOUT_5 = (200, {"stdout": "TIMEOUT\n", "stderr": "", "exit_code": 5, "exit_signal": 0})


async def test_fly_408_is_unknown_for_an_assigned_look_and_not_ready_elsewhere():
    svc = _real_svc(DEADLINE_408)
    with pytest.raises(ReadinessUnknown):
        await svc.assigned_browser_ready("m1")
    # The start gate and the hot path keep their meaning.
    assert await svc.browser_ready("m1") is False


async def test_the_scripts_own_timeout_is_not_ready_for_both():
    svc = _real_svc(TIMEOUT_5)
    assert await svc.assigned_browser_ready("m1") is False
    assert await svc.browser_ready("m1") is False


async def test_408s_on_every_look_never_end_a_session(factory, clock):
    await _assigned(factory)
    svc = _real_svc(DEADLINE_408)
    streaks = NotReadyStreaks(clock)

    await _passes(svc, factory, streaks, clock, 5)

    assert streaks.count(("m1", 4, "s1")) == 0
    assert not await _ended(factory)
    assert (await row(factory, "m1")).pool == "assigned"


async def test_three_probe_timeouts_through_the_real_service_end_it(factory, clock):
    await _assigned(factory)
    svc = _real_svc(TIMEOUT_5)
    streaks = NotReadyStreaks(clock)

    await _passes(svc, factory, streaks, clock, 3)

    assert (await session_row(factory, "s1")).release_reason == "browser_not_ready"


async def test_the_assigned_look_sends_the_slower_probe_and_the_others_do_not():
    import json

    seen = []
    svc = _real_svc((200, {"stdout": "READY\n", "exit_code": 0, "exit_signal": 0}), seen)

    await svc.assigned_browser_ready("m1")
    await svc.browser_ready("m1")

    slow, fast = seen
    slow_body, fast_body = json.loads(slow.content), json.loads(fast.content)
    assert slow_body == {"command": machine_service.ASSIGNED_PROBE_COMMAND, "timeout": 12}
    assert "timeout:10000," in slow_body["command"][2]
    assert slow.extensions["timeout"]["read"] == 15
    assert fast_body == {"command": machine_service.READY_PROBE_COMMAND, "timeout": 5}
    assert "timeout:3000," in fast_body["command"][2]
    assert fast.extensions["timeout"]["read"] == 8
    # One script, two timeouts: nothing else differs.
    assert slow_body["command"][2].replace("timeout:10000,", "timeout:3000,") == fast_body["command"][2]


async def test_the_dead_watcher_runs_the_slower_probe_on_assigned_machines(factory):
    import json

    await _assigned(factory)
    seen = []
    svc = _real_svc((200, {"stdout": "READY\n", "exit_code": 0, "exit_signal": 0}), seen)

    await run_once(svc, factory)

    (look,) = [r for r in seen if r.url.path.endswith("/exec")]
    assert json.loads(look.content)["timeout"] == 12
    assert "timeout:10000," in json.loads(look.content)["command"][2]
