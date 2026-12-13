"""Shared helpers for the unit tests of the workers and pool stop.

The database is a SQLite *file*, not the in-memory database of conftest.py:
in-memory SQLite shares one connection, so a second session would see writes
that were never committed. Here each session has its own connection, which is
what lets a test prove that something was committed before a Fly call.
"""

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


def fly(machine_id: str, state: str, *, critical: bool = False, **overrides) -> dict:
    """An entry of the Fly machine list, old enough to be past any grace."""
    entry = {
        "id": machine_id,
        "state": state,
        "name": f"browser-{machine_id}",
        "created_at": (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat(),
        "checks": [{"name": "steel_health", "status": "critical" if critical else "passing"}],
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


def boot_browser(svc: MagicMock, probes: int = 0) -> MagicMock:
    """Give the mocked MachineService ``svc`` a browser with a boot, as on
    real Fly: Fly reports a machine started at once, but its browser
    answers its health check only some time later.

    ``svc.browser_healthy`` answers True only for a machine whose last
    power call through ``svc`` was ``start_machine``, and only once
    ``probes`` probes (``svc.browser_boot[machine_id]`` overrides it for one
    machine) have failed since that start: the boot, counted in probes so
    no test waits in real time for it. A machine never started through
    ``svc``, or stopped since, has no browser listening. ``None`` as a boot
    means the browser never answers. ``svc.health_probes`` records every
    probe as ``(machine_id, ip, healthy, starts)``, ``starts`` being
    how many starts had been sent to the machine. Returns ``svc``."""
    svc.browser_boot = {}
    svc.health_probes = []

    async def healthy(machine_id, ip):
        starts = sum(
            1 for name, args, _ in svc.mock_calls
            if name == "start_machine" and args[:1] == (machine_id,)
        )
        running = last_power_call(svc, machine_id) == "start_machine"
        boot = svc.browser_boot.get(machine_id, probes)
        # Probes since the latest start: those recorded after it.
        since = [p for p in svc.health_probes if p[0] == machine_id and p[3] == starts]
        answer = running and boot is not None and len(since) >= boot
        svc.health_probes.append((machine_id, ip, answer, starts))
        return answer

    svc.browser_healthy = AsyncMock(side_effect=healthy)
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
