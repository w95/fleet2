"""``GET /ready``: a bounded database check, with details for the admin.

Unit tier: SQLite for the real query path, and a scripted session for
failures and for a database that never answers. The real Postgres query,
its statement timeout and the application deadline against a real server
are in tests/pg/test_ready.py.
"""

import asyncio
import tomllib
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from app.config import settings
from app.db import engine as db_engine
from app.db import operations as ops
from app.main import app
from app.routers import ready
from app.workers import dead_watcher, destroy_processor, leader, replenisher, ttl_enforcer
from app.workers.cycles import WORKERS, WorkerCycles
from app.workers.phases import NotLeader
from tests.leader_support import FakeClock, Switch, run_cycles

ADMIN_TOKEN = "admin-token-for-ready-tests"
ADMIN = {"Authorization": f"Bearer {ADMIN_TOKEN}"}

# Text a driver error might carry. It must never reach a response.
SECRET = "password=hunter2 host=db.internal.example"

BASIC_READY = {"status": "ready"}
NO_CYCLES = {worker: None for worker in WORKERS}


@pytest.fixture(autouse=True)
def admin_token(monkeypatch):
    monkeypatch.setattr(settings, "admin_token", ADMIN_TOKEN)


@pytest.fixture(autouse=True)
def fresh_checks():
    """No check in flight and no cached result from another test."""
    ready.reset()
    yield
    ready.reset()


def not_ready_body(resp, **extra) -> dict:
    """The 503 body: the probe's fields and the error format's, with the
    request ID the response's header carries."""
    return {
        "status": "not_ready",
        "reason": "database",
        "detail": ready.NOT_READY_DETAIL,
        "code": "not_ready",
        "request_id": resp.headers["x-request-id"],
        **extra,
    }


@pytest.fixture(autouse=True)
def cycles(monkeypatch):
    """A cycle record of the test's own, on a clock the test moves."""
    clock = FakeClock()
    record = WorkerCycles(clock=clock)
    monkeypatch.setattr(ready, "worker_cycles", record)
    return SimpleNamespace(record=record, clock=clock)


@pytest.fixture(autouse=True)
def no_lease(monkeypatch):
    """As without a lifespan: no worker lease on the app, unless a test sets one."""
    if hasattr(app.state, "worker_lease"):
        monkeypatch.delattr(app.state, "worker_lease")


@pytest.fixture
def database(monkeypatch, session_factory):
    """The app's session factory is the test's SQLite database."""
    monkeypatch.setattr(db_engine, "async_session_factory", session_factory)
    return session_factory


@pytest_asyncio.fixture
async def client():
    # No lifespan: no workers, no lease task, nothing else touches the database.
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


def set_lease(monkeypatch, lease) -> None:
    monkeypatch.setattr(app.state, "worker_lease", lease, raising=False)


# --- A scripted database ---------------------------------------------------


class ScriptedSession:
    """An ``AsyncSession`` stand-in on the Postgres dialect: records every
    statement, and fails or hangs on the first one whose text contains
    ``trigger``. ``close_seconds`` makes its close slow, as invalidating a
    connection whose server is gone can be."""

    def __init__(self, script: "Script") -> None:
        self.script = script

    def get_bind(self):
        return SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))

    async def __aenter__(self):
        self.script.open += 1
        self.script.max_open = max(self.script.max_open, self.script.open)
        return self

    async def __aexit__(self, *exc):
        self.script.closing += 1
        try:
            await asyncio.sleep(self.script.close_seconds)
        finally:
            self.script.open -= 1
        self.script.closed += 1
        return False

    async def execute(self, statement, *args, **kwargs):
        sql = str(statement)
        self.script.statements.append(sql)
        if self.script.trigger and self.script.trigger in sql:
            if self.script.error is not None:
                raise self.script.error
            try:
                await asyncio.Event().wait()  # never answers
            except asyncio.CancelledError:
                self.script.cancelled += 1
                raise
        if self.script.delay:
            await asyncio.sleep(self.script.delay)
        return SimpleNamespace(one_or_none=lambda: None)


class Script:
    def __init__(self, trigger: str | None = None, error: BaseException | None = None,
                 delay: float = 0.0, close_seconds: float = 0.0) -> None:
        self.trigger = trigger
        self.error = error
        self.delay = delay
        self.close_seconds = close_seconds
        self.statements: list[str] = []
        self.open = 0
        self.max_open = 0
        self.closing = 0
        self.closed = 0
        self.cancelled = 0

    def factory(self):
        return lambda: ScriptedSession(self)

    @property
    def checks(self) -> int:
        """How many checks reached the database (one SELECT 1 each)."""
        return self.statements.count("SELECT 1")

    @property
    def lease_reads(self) -> int:
        return sum("worker_leases" in s for s in self.statements)


def scripted(monkeypatch, **kwargs) -> Script:
    script = Script(**kwargs)
    monkeypatch.setattr(db_engine, "async_session_factory", script.factory())
    return script


def driver_error() -> OperationalError:
    return OperationalError("SELECT 1", {}, Exception(f"connection failed: {SECRET}"))


async def unwound() -> None:
    """Let checks abandoned at the deadline finish unwinding."""
    for _ in range(100):
        if not ready._abandoned:
            return
        await asyncio.sleep(0.01)
    raise AssertionError("an abandoned check never unwound")


# --- Ready ----------------------------------------------------------------


async def test_ready_when_the_query_answers(database, client):
    resp = await client.get("/ready")

    assert resp.status_code == 200
    assert resp.json() == BASIC_READY


async def test_the_query_runs_after_its_database_bounds(monkeypatch, client):
    script = scripted(monkeypatch)

    resp = await client.get("/ready")

    assert resp.status_code == 200
    bounds = [
        f"SET LOCAL statement_timeout = '{ready.READY_DB_TIMEOUT}'",
        f"SET LOCAL lock_timeout = '{ready.READY_DB_TIMEOUT}'",
        f"SET LOCAL idle_in_transaction_session_timeout = '{ready.READY_IDLE_TIMEOUT}'",
    ]
    # SELECT 1, then the lease row, each in a bounded transaction of its own.
    assert script.statements[:4] == [*bounds, "SELECT 1"]
    assert script.statements[4:7] == bounds
    assert "worker_leases" in script.statements[7]
    assert len(script.statements) == 8
    assert script.closed == 2


def test_the_database_bound_falls_inside_the_deadline():
    assert ready.READY_DB_TIMEOUT == "1s"
    assert 1.0 < ready.READY_DEADLINE_SECONDS <= 2.0


# --- Not ready ------------------------------------------------------------


async def test_a_failing_query_answers_503_without_the_error(monkeypatch, client, caplog):
    scripted(monkeypatch, trigger="SELECT 1", error=driver_error())

    resp = await client.get("/ready")

    assert resp.status_code == 503
    assert resp.json() == not_ready_body(resp)
    assert SECRET not in resp.text
    assert "Readiness check failed" in caplog.text  # logged, not returned


async def test_a_database_that_cannot_be_reached_answers_503(monkeypatch, client):
    # Fails on the first statement, as a refused connection does.
    scripted(monkeypatch, trigger="statement_timeout", error=ConnectionRefusedError(SECRET))

    resp = await client.get("/ready")

    assert resp.status_code == 503
    assert resp.json() == not_ready_body(resp)
    assert SECRET not in resp.text


async def test_an_unexpected_error_answers_503(monkeypatch, client):
    scripted(monkeypatch, trigger="SELECT 1", error=RuntimeError(SECRET))

    resp = await client.get("/ready")

    assert resp.status_code == 503
    assert resp.json() == not_ready_body(resp)


@pytest.mark.parametrize(
    "trigger", ["statement_timeout", "SELECT 1"], ids=["connecting", "querying"]
)
async def test_a_database_that_never_answers_answers_503_at_the_deadline(
    monkeypatch, client, trigger
):
    monkeypatch.setattr(ready, "READY_DEADLINE_SECONDS", 0.2)
    script = scripted(monkeypatch, trigger=trigger)
    loop = asyncio.get_running_loop()

    began = loop.time()
    resp = await client.get("/ready")
    took = loop.time() - began

    assert resp.status_code == 503
    assert resp.json() == not_ready_body(resp)
    assert 0.19 <= took < 1.0
    # The check was cancelled, and its session closed, in the background.
    await unwound()
    assert script.cancelled == 1
    assert script.closed == 1


async def test_a_slow_close_after_the_deadline_does_not_hold_the_answer(monkeypatch, client):
    monkeypatch.setattr(ready, "READY_DEADLINE_SECONDS", 0.2)
    script = scripted(monkeypatch, trigger="SELECT 1", close_seconds=1.0)
    loop = asyncio.get_running_loop()

    began = loop.time()
    resp = await client.get("/ready")
    took = loop.time() - began

    assert resp.status_code == 503
    assert took < 0.8
    assert script.closing == 1 and script.closed == 0  # still closing on its own
    await asyncio.sleep(1.0)
    await unwound()
    assert script.closed == 1


async def test_the_application_deadline_covers_a_check_that_is_merely_slow(monkeypatch, client):
    monkeypatch.setattr(ready, "READY_DEADLINE_SECONDS", 0.2)
    scripted(monkeypatch, delay=0.1)  # four statements, 0.1s each

    resp = await client.get("/ready")

    assert resp.status_code == 503
    await unwound()


# --- One check at a time, reused for a second ------------------------------


async def test_a_flood_of_probes_runs_one_check_on_one_connection(monkeypatch, client):
    # Each statement takes a while, so the check is in flight while every
    # probe arrives.
    script = scripted(monkeypatch, delay=0.02)

    responses = await asyncio.gather(
        *(client.get("/ready", headers=ADMIN if i % 2 else {}) for i in range(50))
    )

    assert {r.status_code for r in responses} == {200}
    assert script.checks == 1
    assert script.lease_reads == 1  # the admin's details come from the same check
    assert script.max_open == 1  # never more than one pooled connection


async def test_a_probe_within_the_cache_runs_no_check(monkeypatch, client):
    script = scripted(monkeypatch)

    first = await client.get("/ready")
    second = await client.get("/ready", headers=ADMIN)

    assert (first.status_code, second.status_code) == (200, 200)
    assert script.checks == 1
    assert second.json()["lease"] == {
        "holder": None, "expires_at": None, "holder_is_this_instance": False,
    }


async def test_a_probe_after_the_cache_expires_runs_a_new_check(monkeypatch, client):
    monkeypatch.setattr(ready, "READY_CACHE_SECONDS", 0.05)
    script = scripted(monkeypatch)

    assert (await client.get("/ready")).status_code == 200
    await asyncio.sleep(0.1)
    assert (await client.get("/ready")).status_code == 200

    assert script.checks == 2


def test_the_cache_is_about_a_second():
    assert ready.READY_CACHE_SECONDS == 1.0


async def test_a_failure_is_cached_too_and_a_new_check_sees_the_recovery(
    monkeypatch, client
):
    monkeypatch.setattr(ready, "READY_CACHE_SECONDS", 0.05)
    script = scripted(monkeypatch, trigger="SELECT 1", error=driver_error())

    assert (await client.get("/ready")).status_code == 503
    script.error = None
    script.trigger = None
    assert (await client.get("/ready")).status_code == 503  # the cached failure
    await asyncio.sleep(0.1)
    assert (await client.get("/ready")).status_code == 200

    assert script.checks == 2
    assert script.statements.count("SELECT 1") == 2


async def test_a_caller_that_goes_away_does_not_cancel_the_shared_check(monkeypatch):
    script = scripted(monkeypatch, delay=0.05)

    leaving = asyncio.create_task(ready._flight.result())
    await asyncio.sleep(0.01)
    leaving.cancel()
    result = await ready._flight.result()

    assert leaving.cancelled()
    assert result.ready is True
    assert script.checks == 1


async def test_a_check_in_flight_answers_every_caller_with_its_own_request_id(
    monkeypatch, client
):
    scripted(monkeypatch, trigger="SELECT 1", error=driver_error(), delay=0.02)

    responses = await asyncio.gather(
        *(client.get("/ready", headers={"X-Request-ID": f"probe-{i}"}) for i in range(5))
    )

    assert [r.json()["request_id"] for r in responses] == [f"probe-{i}" for i in range(5)]
    assert all(r.json() == not_ready_body(r) for r in responses)


# --- The 503 in the error format -------------------------------------------


async def test_the_503_carries_the_error_formats_fields(monkeypatch, client):
    scripted(monkeypatch, trigger="SELECT 1", error=driver_error())

    resp = await client.get("/ready", headers={"X-Request-ID": "ready-req-1"})

    assert resp.status_code == 503
    body = resp.json()
    assert body == {
        "status": "not_ready",
        "reason": "database",
        "detail": "The database is not ready",
        "code": "not_ready",
        "request_id": "ready-req-1",
    }
    assert resp.headers["x-request-id"] == "ready-req-1"


async def test_the_503_request_id_is_the_header_one_when_none_was_sent(monkeypatch, client):
    scripted(monkeypatch, trigger="SELECT 1", error=driver_error())

    resp = await client.get("/ready")

    assert resp.json()["request_id"] == resp.headers["x-request-id"]


async def test_a_200_carries_no_error_fields(database, client):
    resp = await client.get("/ready", headers={"X-Request-ID": "ready-req-2"})

    assert resp.json() == BASIC_READY
    assert resp.headers["x-request-id"] == "ready-req-2"


# --- Who asks -------------------------------------------------------------


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"Authorization": "Bearer wrong-token"},
        {"Authorization": f"Bearer {ADMIN_TOKEN}x"},
        {"Authorization": f"Basic {ADMIN_TOKEN}"},
        {"Authorization": ADMIN_TOKEN},
        {"Authorization": "Bearer"},
    ],
    ids=["none", "wrong", "longer", "basic-scheme", "no-scheme", "empty-bearer"],
)
async def test_anyone_else_gets_the_basic_body_and_never_401(database, client, headers):
    resp = await client.get("/ready", headers=headers)

    assert resp.status_code == 200
    assert resp.json() == BASIC_READY


async def test_an_api_key_is_not_the_admin_token(monkeypatch, database, client):
    monkeypatch.setattr(settings, "api_keys", "consumer-key")

    resp = await client.get("/ready", headers={"Authorization": "Bearer consumer-key"})

    assert resp.json() == BASIC_READY


async def test_without_an_admin_token_configured_nobody_gets_details(
    monkeypatch, database, client
):
    monkeypatch.setattr(settings, "admin_token", "")

    resp = await client.get("/ready", headers={"Authorization": "Bearer anything"})

    assert resp.json() == BASIC_READY


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong"}], ids=["none", "wrong"])
async def test_anyone_else_gets_the_basic_503_too(monkeypatch, client, headers):
    scripted(monkeypatch, trigger="SELECT 1", error=driver_error())

    resp = await client.get("/ready", headers=headers)

    assert resp.status_code == 503
    assert resp.json() == not_ready_body(resp)


# --- The admin's details --------------------------------------------------


async def test_admin_sees_the_lease_this_instance_holds(monkeypatch, database, client):
    lease = leader.LeaderLease(database, holder="this-instance-0001")
    assert await lease.attempt() == leader.HELD
    set_lease(monkeypatch, lease)

    resp = await client.get("/ready", headers=ADMIN)

    assert resp.status_code == 200
    body = resp.json()
    async with database() as db:
        holder, expires_at = await ops.read_lease(db, leader.LEASE_NAME)
    assert body["status"] == "ready"
    assert "reason" not in body
    assert body["lease"] == {
        "holder": "this-instance-0001",
        "expires_at": body["lease"]["expires_at"],
        "holder_is_this_instance": True,
    }
    assert holder == "this-instance-0001"
    assert datetime.fromisoformat(body["lease"]["expires_at"]) == expires_at.replace(
        tzinfo=timezone.utc
    )
    assert body["leading"] is True
    assert body["seconds_since_last_cycle"] == NO_CYCLES


async def test_admin_sees_a_lease_another_instance_holds(monkeypatch, database, client):
    async with database() as db:
        assert await ops.acquire_lease(db, leader.LEASE_NAME, "other-instance-0002", 30)
        await db.commit()
    lease = leader.LeaderLease(database, holder="this-instance-0001")
    assert await lease.attempt() == leader.NOT_HELD
    set_lease(monkeypatch, lease)

    body = (await client.get("/ready", headers=ADMIN)).json()

    assert body["lease"]["holder"] == "other-instance-0002"
    assert body["lease"]["holder_is_this_instance"] is False
    assert body["leading"] is False


async def test_the_row_can_name_this_instance_while_it_no_longer_leads(
    monkeypatch, database, client
):
    clock = FakeClock()
    lease = leader.LeaderLease(database, holder="this-instance-0001", clock=clock)
    assert await lease.attempt() == leader.HELD
    clock.stall()  # the local deadline passed; the row has not expired yet
    set_lease(monkeypatch, lease)

    body = (await client.get("/ready", headers=ADMIN)).json()

    assert body["lease"]["holder_is_this_instance"] is True
    assert body["leading"] is False


async def test_admin_sees_no_holder_when_there_is_no_row(monkeypatch, database, client):
    set_lease(monkeypatch, leader.LeaderLease(database, holder="this-instance-0001"))

    body = (await client.get("/ready", headers=ADMIN)).json()

    assert body["lease"] == {"holder": None, "expires_at": None, "holder_is_this_instance": False}
    assert body["leading"] is False


async def test_without_a_lifespan_nothing_leads(database, client):
    async with database() as db:
        assert await ops.acquire_lease(db, leader.LEASE_NAME, "other-instance-0002", 30)
        await db.commit()

    body = (await client.get("/ready", headers=ADMIN)).json()

    assert body["lease"]["holder_is_this_instance"] is False
    assert body["leading"] is False


async def test_admin_sees_seconds_since_each_loops_last_cycle(database, client, cycles):
    cycles.record.completed("replenisher")
    cycles.clock.advance(2.5)
    cycles.record.completed("dead_watcher")
    cycles.clock.advance(0.25)

    body = (await client.get("/ready", headers=ADMIN)).json()

    assert body["seconds_since_last_cycle"] == {
        "ttl_enforcer": None,
        "replenisher": 2.75,
        "destroy_processor": None,
        "dead_watcher": 0.25,
    }


async def test_admin_still_gets_process_details_when_not_ready(monkeypatch, client, cycles):
    scripted(monkeypatch, trigger="SELECT 1", error=driver_error())
    cycles.record.completed("ttl_enforcer")
    cycles.clock.advance(1.0)

    resp = await client.get("/ready", headers=ADMIN)

    assert resp.status_code == 503
    assert resp.json() == {
        **not_ready_body(resp),
        "lease": None,
        "leading": False,
        "seconds_since_last_cycle": {**NO_CYCLES, "ttl_enforcer": 1.0},
    }
    assert SECRET not in resp.text


async def test_a_lease_that_cannot_be_read_does_not_change_the_status(database, client, caplog):
    async with database() as db:
        await db.execute(text("DROP TABLE worker_leases"))
        await db.commit()

    resp = await client.get("/ready", headers=ADMIN)

    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ready"
    assert body["lease"] is None
    assert "could not read the worker lease" in caplog.text
    assert "worker_leases" not in resp.text


async def test_the_lease_read_has_only_what_is_left_of_the_deadline(monkeypatch, client):
    # SELECT 1 answers just inside the deadline; the lease read then never
    # answers. The whole request still answers within about the deadline.
    monkeypatch.setattr(ready, "READY_DEADLINE_SECONDS", 0.3)
    scripted(monkeypatch, trigger="worker_leases")
    real = ready._select_one

    async def slow_select_one(db):
        await real(db)
        await asyncio.sleep(0.2)

    monkeypatch.setattr(ready, "_select_one", slow_select_one)
    loop = asyncio.get_running_loop()

    began = loop.time()
    resp = await client.get("/ready", headers=ADMIN)
    took = loop.time() - began

    assert resp.status_code == 200
    assert resp.json()["lease"] is None
    assert took < 0.8
    await unwound()


# --- /health is untouched -------------------------------------------------


async def test_health_stays_ok_while_the_database_is_down(monkeypatch, client):
    script = scripted(monkeypatch, trigger="", error=driver_error())

    resp = await client.get("/health")

    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "version": "1.0.0"}
    assert script.statements == []


def test_fly_routes_on_health_not_ready():
    fly = tomllib.loads((Path(__file__).resolve().parents[2] / "fly.toml").read_text())

    checks = fly["http_service"]["checks"]
    assert [check["path"] for check in checks] == ["/health"]


# --- The cycle record -----------------------------------------------------


def test_no_loop_has_completed_a_cycle_at_first():
    assert WorkerCycles(clock=FakeClock()).seconds_since_last() == NO_CYCLES


def test_each_loop_has_its_own_last_cycle():
    clock = FakeClock()
    record = WorkerCycles(clock=clock)

    record.completed("destroy_processor")
    clock.advance(3.0)
    record.completed("destroy_processor")
    clock.advance(1.5)

    assert record.seconds_since_last() == {**NO_CYCLES, "destroy_processor": 1.5}

    record.clear()
    assert record.seconds_since_last() == NO_CYCLES


LOOPS = {
    "ttl_enforcer": (ttl_enforcer, "run_once"),
    "replenisher": (replenisher, "run_once"),
    "destroy_processor": (destroy_processor, "process_one"),
    "dead_watcher": (dead_watcher, "run_once"),
}


def loop_of(name: str, leadership):
    svc = AsyncMock()
    if name == "ttl_enforcer":
        return ttl_enforcer.ttl_enforcer_loop(svc, svc, svc, AsyncMock(), leadership=leadership)
    module, _ = LOOPS[name]
    return getattr(module, f"{name}_loop")(svc, AsyncMock(), leadership=leadership)


def test_every_loop_is_reported():
    assert set(WORKERS) == set(LOOPS)


@pytest.fixture
def loop_record(monkeypatch):
    """The cycle record every loop writes to, replaced by the test's own."""
    clock = FakeClock()
    record = WorkerCycles(clock=clock)
    for module, _ in LOOPS.values():
        monkeypatch.setattr(module, "worker_cycles", record)
    return SimpleNamespace(record=record, clock=clock)


@pytest.mark.parametrize("name", LOOPS)
async def test_a_loop_records_a_cycle_that_returns(monkeypatch, loop_record, name):
    module, step = LOOPS[name]
    monkeypatch.setattr(module, step, AsyncMock(return_value=None))

    await run_cycles(monkeypatch, module, loop_of(name, Switch(leading=True)))

    assert loop_record.record.seconds_since_last() == {**NO_CYCLES, name: 0.0}


@pytest.mark.parametrize("name", LOOPS)
@pytest.mark.parametrize(
    "outcome", [NotLeader(), RuntimeError("boom")], ids=["not-leader", "error"]
)
async def test_a_loop_does_not_record_a_cycle_that_raised(
    monkeypatch, loop_record, name, outcome
):
    module, step = LOOPS[name]
    monkeypatch.setattr(module, step, AsyncMock(side_effect=outcome))

    await run_cycles(monkeypatch, module, loop_of(name, Switch(leading=True)), cycles=2)

    assert getattr(module, step).await_count == 2
    assert loop_record.record.seconds_since_last() == NO_CYCLES


@pytest.mark.parametrize("name", LOOPS)
async def test_a_loop_that_does_not_lead_records_nothing(monkeypatch, loop_record, name):
    module, step = LOOPS[name]
    monkeypatch.setattr(module, step, AsyncMock(return_value=None))

    await run_cycles(monkeypatch, module, loop_of(name, Switch(leading=False)), cycles=3)

    getattr(module, step).assert_not_awaited()
    assert loop_record.record.seconds_since_last() == NO_CYCLES


@pytest.mark.parametrize("name", LOOPS)
async def test_the_record_moves_with_each_completed_cycle(monkeypatch, loop_record, name):
    module, step = LOOPS[name]
    outcomes = iter([None, RuntimeError("boom")])

    async def step_fn(*args, **kwargs):
        loop_record.clock.advance(1.0)
        outcome = next(outcomes)
        if outcome is not None:
            raise outcome

    monkeypatch.setattr(module, step, step_fn)

    await run_cycles(monkeypatch, module, loop_of(name, Switch(leading=True)), cycles=2)

    # The first cycle completed at t+1; the second failed at t+2.
    assert loop_record.record.seconds_since_last()[name] == 1.0
