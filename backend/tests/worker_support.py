"""Shared helpers for the unit tests of the workers and pool stop.

The database is a SQLite *file*, not the in-memory database of conftest.py:
in-memory SQLite shares one connection, so a second session would see writes
that were never committed. Here each session has its own connection, which is
what lets a test prove that something was committed before a Fly call.
"""

import time
from datetime import datetime, timedelta, timezone
from math import ceil
from unittest.mock import AsyncMock, MagicMock

from sqlalchemy import delete, insert, select
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from app.config import settings
from app.db.models import Base, Machine, MachineStateTransition, PoolConfig, PoolEvent, Session


async def file_engine(path) -> AsyncEngine:
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        # Migration 0002 guarantees this row and the code fails closed
        # without it; create_all does not make it. ``commit`` replaces it
        # when a test adds a PoolConfig of its own.
        await conn.execute(insert(PoolConfig).values(id=1))
    return engine


def sessions_for(engine: AsyncEngine) -> async_sessionmaker:
    return async_sessionmaker(engine, expire_on_commit=False)


def ago(seconds: float) -> datetime:
    return datetime.utcnow() - timedelta(seconds=seconds)


def machine(machine_id: str, pool: str, **overrides) -> Machine:
    fields = dict(
        id=machine_id,
        pool=pool,
        fly_app="fleet-browsers",
        region="iad",
        size="shared-cpu-2x",
        image="test:latest",
        ip="fdaa::1",
    )
    fields.update(overrides)
    return Machine(**fields)


def session(session_id: str, machine_id: str | None, status: str = "live") -> Session:
    return Session(id=session_id, machine_id=machine_id, status=status, ttl=600)


async def commit(factory, *rows) -> None:
    async with factory() as db:
        if any(isinstance(r, PoolConfig) for r in rows):
            # The row the schema fixture seeded gives way to the test's own.
            await db.execute(delete(PoolConfig))
        db.add_all(rows)
        await db.commit()


async def row(factory, machine_id: str):
    """The stored machine columns, as a new session sees them."""
    table = Machine.__table__
    async with factory() as db:
        return (
            await db.execute(select(table).where(table.c.id == machine_id))
        ).one()


async def session_row(factory, session_id: str):
    table = Session.__table__
    async with factory() as db:
        return (
            await db.execute(select(table).where(table.c.id == session_id))
        ).one()


async def transitions(factory, machine_id: str) -> list[tuple]:
    stmt = (
        select(MachineStateTransition)
        .where(MachineStateTransition.machine_id == machine_id)
        .order_by(MachineStateTransition.id)
    )
    async with factory() as db:
        return [
            (t.from_state, t.to_state, t.reason)
            for t in (await db.execute(stmt)).scalars()
        ]


async def events(factory) -> list[tuple]:
    """(event_type, machine_id, session_id) in the order written."""
    async with factory() as db:
        found = (await db.execute(select(PoolEvent).order_by(PoolEvent.id))).scalars()
        return [(e.event_type, e.machine_id, e.session_id) for e in found]


def fly(
    machine_id: str,
    state: str,
    *,
    critical: bool = False,
    started_ago: float | None = 300,
    **overrides,
) -> dict:
    """An entry of the Fly machine list, old enough to be past any grace:
    created five minutes ago, and last started ``started_ago`` seconds ago
    (a ``start``/``started`` event; None: no events at all), its
    ``steel_health`` check evaluated since."""
    now = time.time()
    started = None if started_ago is None else now - started_ago
    checked = now if started is None else started + min(started_ago, 10) / 2
    shape = health_shape(
        state, "critical" if critical else "passing", checked=checked, started=started
    )
    entry = {
        "id": machine_id,
        "state": state,
        "name": f"browser-{machine_id}",
        "created_at": (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat(),
        **shape,
    }
    entry.update(overrides)
    return entry


def fly_service(
    listed: list[dict] | None = None, actual: list[dict] | None = None
) -> MagicMock:
    """A mocked MachineService. Anything not listed here is not a coroutine,
    so a call to it fails the code under test.

    ``listed`` is what the list answers. ``actual`` is what a read by ID
    answers (404, so None, for an ID not in it); by default the list is
    telling the truth.
    """
    svc = MagicMock()
    svc.list_machines = AsyncMock(return_value=listed or [])
    by_id = {m["id"]: m for m in (listed or [] if actual is None else actual)}
    svc.find_machine = AsyncMock(side_effect=by_id.get)
    svc.stop_machine = AsyncMock()
    svc.destroy_machine = AsyncMock()
    return svc


def cost_cents(seconds: int) -> int:
    return ceil(seconds * (settings.hourly_rate / 3600) * 100)


def last_power_call(svc: MagicMock, machine_id: str) -> str | None:
    """``start_machine`` or ``stop_machine``, whichever of the two was last
    sent to ``machine_id`` through the mock ``svc``, or None if neither was.
    Read from the mock's call record, so a test that replaces either call's
    side effect does not change it."""
    for name, args, _kwargs in reversed(svc.mock_calls):
        if name in ("start_machine", "stop_machine") and args[:1] == (machine_id,):
            return name
    return None


def fly_time(epoch: float) -> str:
    """An instant as Fly writes a check's ``updated_at``."""
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def health_shape(
    state: str,
    status: str,
    *,
    checked: float,
    started: float | None,
    cdp: str | None = None,
    cdp_checked: float | None = None,
) -> dict:
    """The fields Fly's read of a machine carries about its health, in the
    shape captured on real Fly: ``checks`` (``name``, ``status``,
    ``output``, ``updated_at``) for ``steel_health`` and ``chrome_cdp``
    (``cdp``, ``cdp_checked``: its status and time, by default those of
    ``steel_health``; ``cdp="absent"`` leaves it out, as on a machine created
    before it was added) and ``events`` (newest first, the timestamp in
    milliseconds)."""
    outputs = {
        "passing": '{"status":"ok"}',
        "critical": "connect: connection refused",
        "warning": "the machine hasn't started",
    }
    output = outputs.get(status, "")
    events = []
    if started is not None:
        events = [
            {"type": "start", "status": "started", "timestamp": int(started * 1000)},
            {"type": "start", "status": "starting", "timestamp": int(started * 1000) - 800},
        ]
    checks = [
        {"name": "steel_health", "status": status, "output": output,
         "updated_at": fly_time(checked)}
    ]
    cdp = status if cdp is None else cdp
    if cdp != "absent":
        checks.append(
            {"name": "chrome_cdp", "status": cdp, "output": outputs.get(cdp, ""),
             "updated_at": fly_time(checked if cdp_checked is None else cdp_checked)}
        )
    return {"checks": checks, "events": events}


def boot_browser(svc: MagicMock, probes: int = 0) -> MagicMock:
    """Give the mocked MachineService ``svc`` a browser with a boot, as on
    real Fly: Fly reports a machine started at once, but its
    ``steel_health`` check reads ``critical`` until the browser has booted.

    Wraps ``svc.find_machine`` (whatever it answers for the machine's
    state) to add Fly's ``checks`` and ``events``:

    * a machine started through ``svc``: a ``start``/``started`` event at
      the start; ``chrome_cdp`` ``critical`` for the first ``probes`` reads
      after that start (``svc.browser_boot[machine_id]`` overrides it for
      one machine; ``None``: it never passes), then ``passing``, evaluated
      after the start; ``steel_health`` passing from half-way through that
      boot, as Steel answers before Chromium is up. The boot is counted in
      reads so no test waits in real time for it;
    * a machine reading ``started`` that was never started through ``svc``
      (a hot machine): booted long ago, ``passing``;
    * any other state: ``warning``, "the machine hasn't started".

    An answer that already carries ``checks`` is left as it is.
    ``svc.health_reads`` records ``(machine_id, status)`` for every read
    that answered a started machine. Calling it again on a ``svc`` it has
    already wrapped only sets the default boot to ``probes``. Returns
    ``svc``."""
    if isinstance(getattr(svc, "health_reads", None), list):
        svc.browser_boot_default = probes
        return svc
    svc.browser_boot_default = probes
    svc.browser_boot = {}
    svc.health_reads = []
    starts: dict[str, tuple[int, float]] = {}
    reads: dict[tuple[str, int], int] = {}
    base = svc.find_machine.side_effect

    plain = svc.find_machine.return_value

    async def find(machine_id):
        if base is not None:
            found = await base(machine_id)
        else:
            # A fixed answer (or none): the machine runs once a start was
            # its last power call.
            found = plain if isinstance(plain, dict) else {"id": machine_id, "state": "stopped"}
            if last_power_call(svc, machine_id) == "start_machine":
                found = {**found, "state": "started"}
        if not isinstance(found, dict) or "checks" in found:
            return found
        now = time.time()
        sent = sum(
            1 for name, args, _ in svc.mock_calls
            if name == "start_machine" and args[:1] == (machine_id,)
        )
        if sent and starts.get(machine_id, (0, 0.0))[0] != sent:
            starts[machine_id] = (sent, now - 0.01)
        if found.get("state") != "started":
            last = starts.get(machine_id, (0, None))[1]
            return {**found, **health_shape(found.get("state", ""), "warning", checked=now, started=last)}
        if not sent:
            status = "passing"
            shape = health_shape("started", status, checked=now - 590, started=now - 600)
        else:
            started_at = starts[machine_id][1]
            count = reads.get((machine_id, sent), 0)
            reads[(machine_id, sent)] = count + 1
            boot = svc.browser_boot.get(machine_id, svc.browser_boot_default)
            cdp = "passing" if boot is not None and count >= boot else "critical"
            steel = "passing" if boot is None or count >= boot // 2 else "critical"
            if boot is None:
                steel = "passing" if count >= 1 else "critical"
            status = cdp  # what the boot is waiting for
            shape = health_shape(
                "started", steel, checked=now if steel == "passing" else started_at,
                started=started_at, cdp=cdp,
                cdp_checked=now if cdp == "passing" else started_at,
            )
        svc.health_reads.append((machine_id, status))
        return {**found, **shape}

    svc.find_machine = AsyncMock(side_effect=find)
    return svc


def flow_service(state: str = "stopped") -> MagicMock:
    """A mocked MachineService for the three-phase flows: every call a flow
    can make is a coroutine mock. ``find_machine`` reports ``state`` for a
    machine once a stop has been sent to it (what a stop poll reads), and
    ``started`` for one that was started or never touched (what a session's
    hot claim reads: a hot machine is running). An un-mocked
    ``find_machine`` would make a poll spin until its bound, in real
    time."""
    svc = MagicMock()
    svc.create_machine = AsyncMock(return_value={"id": "m_new", "private_ip": "fdaa::9"})
    svc.start_machine = AsyncMock()
    svc.stop_machine = AsyncMock()
    svc.destroy_machine = AsyncMock()
    svc.wait_for_state = AsyncMock(return_value=True)
    svc.cordon = AsyncMock()
    svc.uncordon = AsyncMock()
    svc.set_metadata = AsyncMock()
    svc.update_machine = AsyncMock()
    svc.list_machines = AsyncMock(return_value=[])

    async def find(machine_id):
        stopped = last_power_call(svc, machine_id) == "stop_machine"
        return {
            "id": machine_id,
            "state": state if stopped else "started",
            "private_ip": "fdaa::1",
        }

    svc.find_machine = AsyncMock(side_effect=find)
    return boot_browser(svc)
