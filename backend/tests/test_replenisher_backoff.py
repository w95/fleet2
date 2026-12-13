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
LIMIT_BODY = {"error": "could not reserve resource for machine: organization machine limit reached"}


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
    assert "organization machine limit reached" in line
    assert '{"error":' in line
    assert "next attempt in 10s" in line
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


async def test_failed_creates_back_off_10_20_40_80_then_120_seconds(factory, caplog):
    """One cycle every 10 seconds of the fake clock; a create is sent only
    once the wait since the last failure has passed."""
    await commit(factory, config())
    svc = flow_service()
    failing_creates(svc)
    clock = Clock()
    backoff = replenisher.CreateBackoff(clock)
    sent_at = []
    start = clock.now

    with caplog.at_level(logging.INFO):
        for cycle in range(40):  # 0s to 390s
            clock.now = start + 10 * cycle
            before = svc.create_machine.await_count
            await replenisher.run_once(svc, factory, backoff=backoff)
            if svc.create_machine.await_count > before:
                sent_at.append(clock.now - start)

    assert sent_at == [0, 10, 30, 70, 150, 270, 390]
    delays = [b - a for a, b in zip(sent_at, sent_at[1:])]
    assert delays == [10, 20, 40, 80, 120, 120]
    # The skip is said once per wait, not every cycle: one per wait that
    # spanned a skipped cycle (20, 40, 80, 120 and 120 seconds).
    skips = messages(caplog, "Not creating machines")
    assert len(skips) == 5
    assert "next attempt in 10s" in skips[0]  # at 20s, 10 before the 30s attempt


async def test_a_successful_create_resets_the_backoff(factory):
    await commit(factory, config(desired_pool_size=1))
    svc = flow_service()
    clock = Clock()
    backoff = replenisher.CreateBackoff(clock)
    failing_creates(svc)
    await replenisher.run_once(svc, factory, backoff=backoff)
    clock.now += 10
    await replenisher.run_once(svc, factory, backoff=backoff)
    assert backoff.failures == 2 and backoff.wait_left() == 20

    clock.now += 20
    svc.create_machine.side_effect = None  # Fly accepts it now
    await replenisher.run_once(svc, factory, backoff=backoff)
    assert (backoff.failures, backoff.wait_left()) == (0, 0)
    assert (await row(factory, "m_new")).pool == states.COLD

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


async def test_not_leader_neither_starts_nor_extends_the_backoff(factory):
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
    """Loop cycles 10 seconds apart: the first create fails (wait 10s), the
    second cycle's is sent and fails (wait 20s), the third sends nothing."""
    from tests.leader_support import AlwaysLeads

    await commit(factory, config())
    svc = flow_service()
    failing_creates(svc)
    clock = Clock()
    real_backoff = replenisher.CreateBackoff
    monkeypatch.setattr(replenisher, "CreateBackoff", lambda: real_backoff(clock))
    real_sleep = asyncio.sleep
    cycles = []

    class Stop(BaseException):
        pass

    async def sleep(seconds, *args):
        if seconds == replenisher.INTERVAL_SECONDS:
            cycles.append(svc.create_machine.await_count)
            if len(cycles) == 3:
                raise Stop
            clock.now += seconds
        await real_sleep(0)

    monkeypatch.setattr(replenisher.asyncio, "sleep", sleep)

    with pytest.raises(Stop):
        await replenisher.replenisher_loop(svc, factory, leadership=AlwaysLeads())

    assert cycles == [1, 2, 2]
