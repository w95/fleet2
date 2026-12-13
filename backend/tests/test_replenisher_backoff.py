"""The replenisher's creation backoff, and Fly's reason in its failure logs."""

import asyncio
import json
import logging

import httpx
import pytest
import pytest_asyncio

from app.config import settings
from app.db import states
from app.db.models import PoolConfig
from app.services.machine_service import FLY_ERROR_BODY_CHARS, MachineService, fly_answer
from app.workers import replenisher
from app.workers.phases import FlyCallFailed, NotLeader
from tests.worker_support import commit, file_engine, flow_service, machine, row, sessions_for

TOKEN = "fly-secret-token-do-not-log"
LIMIT_BODY = {"error": "could not reserve resource for machine: insufficient resources available"}


@pytest_asyncio.fixture
async def factory(tmp_path):
    engine = await file_engine(tmp_path / "backoff.db")
    yield sessions_for(engine)
    await engine.dispose()


@pytest.fixture(autouse=True)
def no_rate_limit_sleep(monkeypatch):
    real_sleep = asyncio.sleep

    async def sleep(seconds, *args):
        await real_sleep(0)

    monkeypatch.setattr(replenisher.asyncio, "sleep", sleep)


def config(**fields) -> PoolConfig:
    values = dict(
        id=1, desired_pool_size=5, warm_pool_min=0, max_burst_size=5,
        default_region="iad", machine_size="shared-cpu-2x", machine_memory_mb=2048,
        browser_image="test:latest", paused=False,
    )
    values.update(fields)
    return PoolConfig(**values)


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def refused(status: int = 422, body=LIMIT_BODY) -> httpx.HTTPStatusError:
    """What ``MachineService`` raises when Fly refuses a call: the request
    carries the API token in its headers."""
    request = httpx.Request(
        "POST",
        "https://api.machines.dev/v1/apps/fleet-browsers/machines",
        headers={"Authorization": f"Bearer {TOKEN}"},
    )
    content = body if isinstance(body, str) else json.dumps(body)
    response = httpx.Response(status, request=request, content=content.encode())
    return httpx.HTTPStatusError(f"Client error '{status}'", request=request, response=response)


def failing_creates(svc, error: BaseException | None = None) -> None:
    async def create(**kwargs):
        raise error or refused()

    svc.create_machine.side_effect = create


def messages(caplog, text: str) -> list[str]:
    return [r.getMessage() for r in caplog.records if text in r.getMessage()]


# --- Fly's reason in the log ---


async def test_a_refused_create_logs_flys_status_and_body_and_never_the_token(
    factory, monkeypatch, caplog
):
    """Through the real client: Fly answers 422 with its usual short JSON."""
    await commit(factory, config())
    monkeypatch.setattr(settings, "fly_api_token", TOKEN)
    sent = []

    def fly(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(422, json=LIMIT_BODY)

    async with httpx.AsyncClient(transport=httpx.MockTransport(fly)) as client:
        svc = MachineService(client)
        with caplog.at_level(logging.ERROR):
            await replenisher.run_once(svc, factory)

    assert sent[0].headers["Authorization"] == f"Bearer {TOKEN}"  # it was there to leak
    (line,) = messages(caplog, "Failed to create machine")
    assert "Fly answered 422 Unprocessable Entity" in line
    assert "insufficient resources available" in line
    assert '{"error":' in line
    assert "next attempt in 20s" in line
    assert TOKEN not in line
    assert "\n" not in line
    assert all(TOKEN not in r.getMessage() for r in caplog.records)


def test_flys_answer_is_one_line_cut_at_the_cap_even_when_wrapped():
    """A warm-up's failure arrives wrapped (``bounded_fly``): the answer is
    found through the cause, a long body is cut and its lines joined."""
    long_body = "{\n  \"error\": \"" + "x" * 2000 + "\"\n}"
    try:
        try:
            raise refused(429, long_body)
        except Exception as e:
            raise FlyCallFailed(f"{e!r}") from e
    except FlyCallFailed as wrapped:
        line = fly_answer(wrapped)

    assert line is not None
    assert line.startswith('Fly answered 429 Too Many Requests: { "error": "xxx')
    assert line.endswith("...")
    assert len(line) <= len("Fly answered 429 Too Many Requests: ") + FLY_ERROR_BODY_CHARS + 3
    assert "\n" not in line and TOKEN not in line
    assert fly_answer(RuntimeError("no answer")) is None


async def test_a_refused_cold_start_logs_flys_status_and_body(factory, caplog):
    await commit(factory, config(desired_pool_size=1, warm_pool_min=1), machine("c1", "cold"))
    svc = flow_service()
    svc.start_machine.side_effect = refused(429, {"error": "rate limit exceeded"})

    with caplog.at_level(logging.ERROR):
        await replenisher.run_once(svc, factory)

    (line,) = messages(caplog, "Failed to start cold machine")
    assert 'Fly answered 429 Too Many Requests: {"error": "rate limit exceeded"}' in line
    assert TOKEN not in line
    assert (await row(factory, "c1")).pool == states.STARTING


# --- The backoff ---


async def test_one_failed_create_ends_creation_for_the_cycle(factory):
    await commit(factory, config(desired_pool_size=5, max_burst_size=5))
    svc = flow_service()
    failing_creates(svc)

    await replenisher.run_once(svc, factory, backoff=replenisher.CreateBackoff(Clock()))

    assert svc.create_machine.await_count == 1


class Leading:
    """A ``Leadership`` following a script, one entry per cycle: True leads
    with a passing check, False leads with a check that fails (the cycle
    stops with ``NotLeader``), None is not leading. The last entry repeats."""

    def __init__(self, *script):
        self.script = list(script)

    def begin_cycle(self):
        lead = self.script.pop(0) if len(self.script) > 1 else self.script[0]
        return None if lead is None else (lambda: lead)


async def drive_loop(svc, factory, monkeypatch, *, cycles, leadership=None, work=0.0):
    """Run ``replenisher_loop`` for ``cycles`` cycles on a fake clock, as the
    real loop runs: each cycle takes ``work`` seconds, then the loop sleeps
    ``INTERVAL_SECONDS``. Returns the times, from the first cycle, at which
    a create was sent."""
    from tests.leader_support import AlwaysLeads

    clock = Clock()
    start = clock.now
    real_backoff = replenisher.CreateBackoff
    monkeypatch.setattr(replenisher, "CreateBackoff", lambda: real_backoff(clock))
    sent_at = []
    create = svc.create_machine.side_effect

    async def timed_create(**kwargs):
        sent_at.append(round(clock.now - start, 3))
        return await create(**kwargs)

    svc.create_machine.side_effect = timed_create
    real_run_once = replenisher.run_once

    async def cycle_taking_time(*args, **kwargs):
        try:
            return await real_run_once(*args, **kwargs)
        finally:
            clock.now += work

    monkeypatch.setattr(replenisher, "run_once", cycle_taking_time)
    real_sleep = asyncio.sleep
    done = []

    class Stop(BaseException):
        pass

    async def sleep(seconds, *args):
        if seconds == replenisher.INTERVAL_SECONDS:
            done.append(1)
            if len(done) == cycles:
                raise Stop
            clock.now += seconds
        await real_sleep(0)

    monkeypatch.setattr(replenisher.asyncio, "sleep", sleep)
    with pytest.raises(Stop):
        await replenisher.replenisher_loop(
            svc, factory, leadership=leadership or AlwaysLeads()
        )
    return sent_at


async def test_failed_creates_back_off_20_40_80_then_120_seconds_rounded_up_to_the_cycle(
    factory, monkeypatch, caplog
):
    """Through the loop, each cycle taking 3 seconds, so a cycle starts every
    13: a wait ends at the first cycle after it has passed. Waits of 20, 40,
    80 and 120 seconds from each failure become gaps of 26, 52, 91 and 130."""
    await commit(factory, config())
    svc = flow_service()
    failing_creates(svc)

    with caplog.at_level(logging.INFO):
        sent_at = await drive_loop(svc, factory, monkeypatch, cycles=25, work=3)

    # Cycles start at 0, 13, 26, ... (25 cycles: up to 312).
    assert all(t % 13 == 0 for t in sent_at)
    assert sent_at == [0, 26, 78, 169, 299]
    delays = [b - a for a, b in zip(sent_at, sent_at[1:])]
    assert delays == [26, 52, 91, 130]
    # The skip is said once per wait, not every cycle: one per failure, each
    # wait spanning at least one cycle (the last one's at 312).
    skips = messages(caplog, "Not creating machines")
    assert len(skips) == 5
    # At 13: the failure at 0 waits until 20, 7 seconds away.
    assert "1 failed create(s) in a row; next attempt in 7s" in skips[0]
    failed = messages(caplog, "Failed to create machine")
    assert [m.split("next attempt in ")[1].split("s ")[0] for m in failed] == [
        "20", "40", "80", "120", "120",
    ]


def test_a_wait_under_a_second_is_said_as_one_second(caplog):
    clock = Clock()
    backoff = replenisher.CreateBackoff(clock)
    backoff.failed()
    clock.now += replenisher.CREATE_BACKOFF_BASE_SECONDS - 0.4

    with caplog.at_level(logging.WARNING):
        assert backoff.holds()

    (line,) = messages(caplog, "Not creating machines")
    assert line.endswith("next attempt in 1s")


async def test_a_set_up_that_did_not_complete_backs_off_like_a_failed_create(
    factory, caplog
):
    """Fly accepts the create but the set-up fails (a 429 on the stop):
    the machine stays provisioning for the dead watcher, and the next create
    waits as after a refused one, instead of churning a machine a cycle."""
    await commit(factory, config(desired_pool_size=5))
    svc = flow_service()
    numbered = iter(range(1, 100))

    async def create(**kwargs):
        return {"id": f"m_new_{next(numbered)}", "private_ip": "fdaa::9"}

    svc.create_machine.side_effect = create
    svc.stop_machine.side_effect = refused(429, {"error": "rate limit exceeded"})
    clock = Clock()
    backoff = replenisher.CreateBackoff(clock)

    with caplog.at_level(logging.WARNING):
        await replenisher.run_once(svc, factory, backoff=backoff)
        assert svc.create_machine.await_count == 1
        assert (backoff.failures, backoff.wait_left()) == (1, 20)
        (line,) = messages(caplog, "set-up did not complete")
        assert line == (
            "Machine set-up did not complete; next create attempt in 20s "
            "(1 failed in a row)"
        )
        assert (await row(factory, "m_new_1")).pool == states.PROVISIONING

        clock.now += replenisher.INTERVAL_SECONDS
        await replenisher.run_once(svc, factory, backoff=backoff)
        assert svc.create_machine.await_count == 1  # still waiting

        clock.now += replenisher.INTERVAL_SECONDS
        await replenisher.run_once(svc, factory, backoff=backoff)
        assert svc.create_machine.await_count == 2
        assert (backoff.failures, backoff.wait_left()) == (2, 40)


async def test_a_set_up_cut_short_by_a_pool_stop_leaves_the_backoff_as_it_is(
    factory, caplog
):
    """Pool stop commits while the set-up's stop is in flight: it queues the
    provisioning row for destroy (a new generation), so the set-up's next
    re-check finds it taken over and the create returns INCOMPLETE. An
    operator's action, not a failure: no wait, no error line."""
    from app.db.operations import transition_machine, upsert_pool_config

    await commit(factory, config(desired_pool_size=5))
    svc = flow_service()

    async def stop_and_pool_stop(machine_id, *args, **kwargs):
        async with factory() as db:
            await upsert_pool_config(db, paused=True)
            await transition_machine(
                db, machine_id, states.DESTROY_QUEUE, {states.PROVISIONING},
                reason="pool_stop",
            )
            await db.commit()

    svc.stop_machine.side_effect = stop_and_pool_stop
    clock = Clock()
    backoff = replenisher.CreateBackoff(clock)
    backoff.failed()
    clock.now += replenisher.CREATE_BACKOFF_BASE_SECONDS  # the wait is over

    with caplog.at_level(logging.INFO):
        await replenisher.run_once(svc, factory, backoff=backoff)

    assert svc.create_machine.await_count == 1  # and none after it
    assert (await row(factory, "m_new")).pool == states.DESTROY_QUEUE
    assert (backoff.failures, backoff.wait_left()) == (1, 0)
    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == []
    assert messages(caplog, "cut short by a pool stop")


async def test_a_created_or_adopted_machine_resets_the_backoff(factory):
    await commit(factory, config(desired_pool_size=1))
    svc = flow_service()
    clock = Clock()
    backoff = replenisher.CreateBackoff(clock)
    failing_creates(svc)
    await replenisher.run_once(svc, factory, backoff=backoff)
    clock.now += 20
    await replenisher.run_once(svc, factory, backoff=backoff)
    assert backoff.failures == 2 and backoff.wait_left() == 40

    clock.now += 40
    svc.create_machine.side_effect = None  # Fly accepts it now
    await replenisher.run_once(svc, factory, backoff=backoff)
    assert (backoff.failures, backoff.wait_left()) == (0, 0)
    assert (await row(factory, "m_new")).pool == states.COLD

    # Adopted: the dead watcher registered it first. Also a reset.
    backoff.failed()
    clock.now += 20
    await commit(factory, config(desired_pool_size=3), machine("m_taken", "destroy_queue"))
    svc.create_machine.return_value = {"id": "m_taken", "private_ip": "fdaa::9"}
    await replenisher.run_once(svc, factory, backoff=backoff)
    assert (backoff.failures, backoff.wait_left()) == (0, 0)

    # The next failure starts over at the first wait.
    assert backoff.failed() == replenisher.CREATE_BACKOFF_BASE_SECONDS


async def test_warm_ups_go_on_while_creation_backs_off(factory, caplog):
    await commit(
        factory,
        config(desired_pool_size=5, warm_pool_min=1),
        machine("c1", "cold"),
    )
    svc = flow_service()
    backoff = replenisher.CreateBackoff(Clock())
    backoff.failed()

    with caplog.at_level(logging.WARNING):
        await replenisher.run_once(svc, factory, backoff=backoff)

    svc.create_machine.assert_not_awaited()
    svc.start_machine.assert_awaited_once_with("c1")
    assert (await row(factory, "c1")).pool == states.HOT
    assert len(messages(caplog, "Not creating machines")) == 1


async def test_a_not_leader_cycle_neither_starts_nor_extends_the_backoff(factory):
    """``run_once`` itself leaves it alone; the loop then resets it (below)."""
    await commit(factory, config())
    svc = flow_service()
    clock = Clock()
    backoff = replenisher.CreateBackoff(clock)

    with pytest.raises(NotLeader):
        await replenisher.run_once(svc, factory, is_leader=lambda: False, backoff=backoff)
    assert (backoff.failures, backoff.wait_left()) == (0, 0)

    backoff.failed()
    clock.now += replenisher.CREATE_BACKOFF_BASE_SECONDS  # the wait is over
    with pytest.raises(NotLeader):
        await replenisher.run_once(svc, factory, is_leader=lambda: False, backoff=backoff)
    assert (backoff.failures, backoff.wait_left()) == (1, 0)
    svc.create_machine.assert_not_awaited()


async def test_a_paused_pool_neither_starts_nor_extends_the_backoff(factory):
    await commit(factory, config())
    svc = flow_service()

    async def create_then_pause(**kwargs):
        from app.db.operations import upsert_pool_config

        async with factory() as db:
            await upsert_pool_config(db, paused=True)
            await db.commit()
        return {"id": "m_new", "private_ip": "fdaa::9"}

    svc.create_machine.side_effect = create_then_pause
    clock = Clock()
    backoff = replenisher.CreateBackoff(clock)
    backoff.failed()
    clock.now += replenisher.CREATE_BACKOFF_BASE_SECONDS

    # The pause arrives between the create and its registration: PAUSED.
    await replenisher.run_once(svc, factory, backoff=backoff)
    assert svc.create_machine.await_count == 1
    assert (backoff.failures, backoff.wait_left()) == (1, 0)

    # Paused from the start: the cycle returns before creating.
    await replenisher.run_once(svc, factory, backoff=backoff)
    assert svc.create_machine.await_count == 1
    assert (backoff.failures, backoff.wait_left()) == (1, 0)


async def test_the_loop_keeps_its_backoff_across_cycles(factory, monkeypatch):
    """Cycles 10 seconds apart: the create at 0 fails (wait 20s), the cycle
    at 10 sends nothing, the one at 20 sends again."""
    await commit(factory, config())
    svc = flow_service()
    failing_creates(svc)

    assert await drive_loop(svc, factory, monkeypatch, cycles=3) == [0, 20]


@pytest.mark.parametrize(
    "script, sent",
    [
        # Fails at 0 (wait 20) and 20 (wait 40, to 60); not leading at 30:
        # back at 40 it sends at once. Kept, it would wait to 60.
        ((True, True, True, None, True), [0, 20, 40]),
        # Fails at 0 (wait 20); at 20 the cycle stops with NotLeader before
        # its create; at 30 it fails again: the first failure in a row
        # (wait 20, to 50), not the second (wait 40, to 70).
        ((True, True, False, True, True, True, True), [0, 30, 50]),
    ],
    ids=["not-leading", "not-leader-mid-cycle"],
)
async def test_losing_the_lease_resets_the_backoff(factory, monkeypatch, script, sent):
    await commit(factory, config())
    svc = flow_service()
    failing_creates(svc)

    assert await drive_loop(
        svc, factory, monkeypatch, cycles=len(script), leadership=Leading(*script)
    ) == sent


def test_flys_answer_turns_control_characters_into_spaces():
    line = fly_answer(refused(500, '{"error": "bad\x1b[31m red\x07\x00 ‮end"}'))

    assert line == 'Fly answered 500 Internal Server Error: {"error": "bad [31m red end"}'
    assert all(c.isprintable() for c in line)


def test_flys_answer_respects_a_suppressed_context():
    try:
        try:
            raise refused()
        except httpx.HTTPStatusError:
            raise RuntimeError("handled; the answer is beside the point") from None
    except RuntimeError as e:
        assert fly_answer(e) is None

    try:
        try:
            raise refused()
        except httpx.HTTPStatusError:
            raise RuntimeError("while handling it")
    except RuntimeError as e:
        assert fly_answer(e).startswith("Fly answered 422")
