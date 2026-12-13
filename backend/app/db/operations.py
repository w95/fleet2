"""Database operations for machines and sessions.

Machine state changes
---------------------
``machines.pool`` is written only by ``transition_machine``,
``finalize_destroyed`` and the three pickers (``claim_hot_machine``,
``claim_cold_machine``, ``pop_destroy_queue``), plus the initial value set by
``create_machine_record``. All of them except the insert go through
``_apply_transition``, which:

* applies the change only if the row still has the state and generation that
  a locked read of the database found, so the guard is never evaluated against
  an ORM object the session loaded earlier;
* reads the database clock once, after the row is locked, and uses that
  instant for ``state_changed_at``, running time (``hot_since`` /
  ``total_hot_seconds``), ``destroyed_at`` and the transition row's
  ``created_at``;
* increments ``generation`` and, on ``destroyed``, sets ``cost_cents``;
* writes the ``machine_state_transitions`` row;
* refreshes the session's copy of the machine, if it has one, so callers that
  hold the ORM object see the new state.

The locking read carries the expected states (and generation), so a row whose
guard fails is not locked. A guard that does not hold is a normal outcome:
the result says so and nothing is written.

Lock order: a transaction that locks more than one of these rows locks the
``pool_config`` row first, then the session, then the machine.
"""

from collections.abc import Callable, Collection
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from math import ceil
from typing import Any, NamedTuple

from sqlalchemy import DateTime, case, delete, event, func, literal, or_, select, text, update
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.engine import Row
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm.util import identity_key
from sqlalchemy.sql.expression import FunctionElement

from app.config import settings
from app.db import states
from app.db.models import (
    BootTimeMetric,
    Machine,
    MachineStateTransition,
    PoolConfig,
    PoolEvent,
    Session,
    SessionExtension,
    WorkerLease,
)


# --- Database clock ---


class utc_now(FunctionElement):
    """The database's current time in UTC, as a naive timestamp.

    Postgres uses clock_timestamp() (the time of the call, not of the
    transaction start), so a transition made late in a long transaction is
    stamped with the time it happened. SQLite returns the text format
    SQLAlchemy stores DateTime values in, so stored values compare as text.
    """

    type = DateTime()
    inherit_cache = True
    name = "utc_now"


@compiles(utc_now)
def _utc_now_default(element, compiler, **kw):  # pragma: no cover - other dialects
    return "CURRENT_TIMESTAMP"


@compiles(utc_now, "postgresql")
def _utc_now_postgresql(element, compiler, **kw):
    return "timezone('UTC', clock_timestamp())"


@compiles(utc_now, "sqlite")
def _utc_now_sqlite(element, compiler, **kw):
    # %f gives milliseconds; pad to the six digits SQLAlchemy writes.
    return "(strftime('%Y-%m-%d %H:%M:%f', 'now') || '000')"


class utc_now_plus(FunctionElement):
    """``utc_now()`` plus a whole number of seconds, on the database clock, in
    the same form as ``utc_now`` so the two compare directly. Takes one
    argument, the seconds, as a SQL expression (``literal(30)``): a bound
    value, so the compiled statement can be cached for any number.
    """

    type = DateTime()
    inherit_cache = True
    name = "utc_now_plus"


@compiles(utc_now_plus, "postgresql")
def _utc_now_plus_postgresql(element, compiler, **kw):
    seconds = compiler.process(element.clauses, **kw)
    return f"(timezone('UTC', clock_timestamp()) + ({seconds}) * interval '1 second')"


@compiles(utc_now_plus, "sqlite")
def _utc_now_plus_sqlite(element, compiler, **kw):
    seconds = compiler.process(element.clauses, **kw)
    # A modifier such as '+30 seconds' (or '-5 seconds').
    return (
        "(strftime('%Y-%m-%d %H:%M:%f', 'now', "
        f"printf('%+d seconds', CAST(({seconds}) AS INTEGER))) || '000')"
    )


async def db_utc_now(db: AsyncSession) -> datetime:
    """Read the database clock (see ``utc_now``)."""
    return (await db.execute(select(utc_now()))).scalar_one()


# --- Lock waits ---

# How long a short transaction waits for any one row lock before it gives up.
LOCK_TIMEOUT_SECONDS = 5
LOCK_TIMEOUT = f"{LOCK_TIMEOUT_SECONDS}s"

# Postgres SQLSTATE for lock_not_available (a lock_timeout or NOWAIT).
_LOCK_NOT_AVAILABLE = "55P03"


def _dialect(db: AsyncSession) -> str:
    return db.get_bind().dialect.name


async def set_statement_timeout(db: AsyncSession, timeout: str) -> None:
    """Bound every statement of the current transaction (``SET LOCAL``),
    on Postgres; nothing on SQLite. A statement that runs out is cancelled
    and the transaction must be rolled back."""
    if _dialect(db) == "postgresql":
        await db.execute(text(f"SET LOCAL statement_timeout = '{timeout}'"))


async def set_lock_timeout(db: AsyncSession, timeout: str = LOCK_TIMEOUT) -> None:
    """Bound every lock wait of the current transaction (``SET LOCAL``).

    Call it first in the transaction. Postgres only; SQLite has no row locks
    and this does nothing there. A wait that runs out raises an error that
    ``is_lock_timeout`` recognises, and the transaction must be rolled back.
    """
    if _dialect(db) == "postgresql":
        await db.execute(text(f"SET LOCAL lock_timeout = '{timeout}'"))


async def set_idle_in_transaction_timeout(db: AsyncSession, timeout: str) -> None:
    """End the session on the server if the current transaction sits idle
    for ``timeout`` (``SET LOCAL``), on Postgres; nothing on SQLite. A client
    that disappears between a statement and its commit then cannot keep the
    rows it locked: the server rolls the transaction back."""
    if _dialect(db) == "postgresql":
        await db.execute(
            text(f"SET LOCAL idle_in_transaction_session_timeout = '{timeout}'")
        )


def bounded_sessions(
    factory: Callable[[], Any],
    *,
    statement_timeout: str,
    idle_timeout: str,
) -> Callable[[], Any]:
    """A session factory like ``factory`` whose every transaction, on
    Postgres, starts with ``SET LOCAL statement_timeout`` and
    ``idle_in_transaction_session_timeout``: the server cancels a statement
    that runs longer, and ends a transaction its client leaves idle (gone
    between a statement and its commit), so no transaction opened from it
    can hold its rows for ever. They are set as each transaction begins,
    before its first statement, so code that opens its own sessions from the
    factory (the shared flows, the claim re-checks) is bounded without
    knowing it; a later ``SET LOCAL`` in the same transaction still wins.
    Nothing on SQLite.

    ``statement_timeout`` must exceed the lock timeout, so that a lock wait
    that runs out is still reported as one (``is_lock_timeout``).

    These bound the database's side only: a server that stops answering
    altogether (a stall, a partition) enforces nothing, so callers bound the
    application's side too.

    Like every factory the flows take, the result is used as ``async with
    factory() as db``. ``factory`` may return an ``AsyncSession`` or an
    async context manager that yields one; a transaction it has already
    begun is bounded at once."""
    statements = (
        f"SET LOCAL statement_timeout = '{statement_timeout}'",
        f"SET LOCAL idle_in_transaction_session_timeout = '{idle_timeout}'",
    )

    def _bound(_session, _transaction, connection) -> None:
        if connection.dialect.name == "postgresql":
            for statement in statements:
                connection.exec_driver_sql(statement)

    @asynccontextmanager
    async def make():
        async with factory() as db:
            event.listen(db.sync_session, "after_begin", _bound)
            if db.in_transaction() and _dialect(db) == "postgresql":
                for statement in statements:
                    await db.execute(text(statement))
            yield db

    return make


def is_lock_timeout(exc: BaseException) -> bool:
    """Whether ``exc`` (or what it wraps) is a lock wait that ran out."""
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if getattr(current, "sqlstate", None) == _LOCK_NOT_AVAILABLE:
            return True
        current = getattr(current, "orig", None) or current.__cause__
    return False


# --- Machine state transitions ---


@dataclass(frozen=True)
class TransitionResult:
    """What a transition did.

    ``applied`` is False when the guard did not hold: no row, a state outside
    the expected set, or a different generation. Nothing was written then.

    ``applied`` is the only authoritative field. When it is False,
    ``from_state`` and ``found_generation`` come from a separate read made
    after the guard failed. Another transaction can commit in between, so
    they describe the row at that later moment and can even show a state
    inside the expected set. Use them for messages, never to decide whether
    the transition happened.
    """

    applied: bool
    machine_id: str
    to_state: str
    # When applied: the state left. When not: the state a later read found
    # (see above). None when there is no such machine.
    from_state: str | None
    # When applied: the generation the guard matched. When not: the
    # generation a later read found. None when there is no such machine.
    found_generation: int | None
    # The generation this transition produced. None when not applied.
    generation: int | None = None

    def __bool__(self) -> bool:
        return self.applied


class _Keep:
    """Type of ``KEEP``."""

    def __repr__(self) -> str:
        return "KEEP"


# Default of a transition's ``session_id``: leave the machine's session link
# as it is.
KEEP = _Keep()


class ClaimedMachine(NamedTuple):
    """A machine a picker claimed, with the generation the claim produced.

    Later writes for the same operation pass ``generation`` as
    ``expected_generation`` so they fail if someone else has moved the machine
    on in the meantime.
    """

    machine: Machine
    generation: int


# Columns the guard reads. The database clock is read separately, after the
# lock is held: Postgres evaluates the select list before it waits for a lock,
# so a clock read here would predate the transition.
def _guard_select(*where: Any):
    return select(
        Machine.id,
        Machine.pool,
        Machine.generation,
        Machine.hot_since,
        Machine.total_hot_seconds,
    ).where(*where)


def _check_states(to_state: str, expected_from: Collection[str]) -> frozenset[str]:
    """Reject unknown state names: a typo would otherwise be a guard that
    never holds."""
    if isinstance(expected_from, str):
        raise TypeError("expected_from must be a collection of states, not a string")
    expected = frozenset(expected_from)
    unknown = (expected | {to_state}) - states.ALL
    if unknown:
        raise ValueError(f"unknown machine state(s): {sorted(unknown)}")
    if not expected:
        raise ValueError("expected_from must name at least one state")
    return expected


def _cost_cents(total_hot_seconds: int) -> int:
    """Cost of a machine's running time, rounded up to a whole cent."""
    if total_hot_seconds <= 0:
        return 0
    return ceil(total_hot_seconds * (settings.hourly_rate / 3600) * 100)


async def _load_machine(db: AsyncSession, machine_id: str) -> Machine | None:
    """Load a machine, overwriting any copy the session already holds."""
    result = await db.execute(
        select(Machine)
        .where(Machine.id == machine_id)
        .execution_options(populate_existing=True)
    )
    return result.scalar_one_or_none()


async def _apply_transition(
    db: AsyncSession,
    row: Row,
    to_state: str,
    reason: str | None,
    session_id: str | None | _Keep = KEEP,
) -> TransitionResult:
    """Write one transition for a row read (and, on Postgres, locked) by
    ``_guard_select``.

    The UPDATE matches only if the row still has the state and generation the
    read found, so it never overwrites a change it did not see. Under
    Postgres the read holds the row lock, so the match is certain.

    ``session_id``, unless ``KEEP``, is written in the same UPDATE, so the
    link changes exactly when the state does.
    """
    # After the lock: the instant the transition happens.
    now = await db_utc_now(db)
    values: dict[str, Any] = {
        "pool": to_state,
        "generation": row.generation + 1,
        "state_changed_at": now,
    }
    if not isinstance(session_id, _Keep):
        values["session_id"] = session_id

    total = row.total_hot_seconds or 0
    if to_state in states.RUNNING:
        if row.hot_since is None:
            values["hot_since"] = now
    elif to_state in states.CLOCK_CLOSING and row.hot_since is not None:
        # The clock may predate the database clock (rows written by older
        # code used the application's clock); never subtract time.
        total += max(0, int((now - row.hot_since).total_seconds()))
        values["total_hot_seconds"] = total
        values["hot_since"] = None

    if to_state == states.DESTROYED:
        values["destroyed_at"] = now
        values["cost_cents"] = _cost_cents(total)

    result = await db.execute(
        update(Machine)
        .where(
            Machine.id == row.id,
            Machine.pool == row.pool,
            Machine.generation == row.generation,
        )
        .values(**values)
        .returning(Machine.generation)
        .execution_options(synchronize_session=False)
    )
    new_generation = result.scalar_one_or_none()
    if new_generation is None:
        return TransitionResult(
            applied=False,
            machine_id=row.id,
            to_state=to_state,
            from_state=row.pool,
            found_generation=row.generation,
        )

    await record_state_transition(
        db, row.id, row.pool, to_state, reason, created_at=now
    )
    # Keep the session's copy, if any, in step with the row.
    if identity_key(Machine, row.id) in db.identity_map:
        await _load_machine(db, row.id)

    return TransitionResult(
        applied=True,
        machine_id=row.id,
        to_state=to_state,
        from_state=row.pool,
        found_generation=row.generation,
        generation=new_generation,
    )


async def _guarded_transition(
    db: AsyncSession,
    machine_id: str,
    to_state: str,
    expected_from: frozenset[str],
    expected_generation: int | None,
    reason: str | None,
    session_id: str | None | _Keep = KEEP,
) -> TransitionResult:
    # The guard is part of the locking read, so a row whose committed state
    # already fails it is skipped without being locked.
    #
    # Under Postgres, a row that matches but is held by another transaction
    # makes this read wait; when the holder ends, the conditions are checked
    # again against the new row. If they now fail, no row is returned, but
    # this transaction may keep the row lock it queued for until it ends.
    # Callers that hold a transaction open after a refused transition can
    # therefore still block others on that row.
    where = [Machine.id == machine_id, Machine.pool.in_(sorted(expected_from))]
    if expected_generation is not None:
        where.append(Machine.generation == expected_generation)
    row = (await db.execute(_guard_select(*where).with_for_update())).one_or_none()
    if row is not None:
        return await _apply_transition(db, row, to_state, reason, session_id)

    # The guard failed. Report what the database holds, without locking it.
    found = (
        await db.execute(
            select(Machine.pool, Machine.generation).where(Machine.id == machine_id)
        )
    ).one_or_none()
    return TransitionResult(
        applied=False,
        machine_id=machine_id,
        to_state=to_state,
        from_state=found.pool if found else None,
        found_generation=found.generation if found else None,
    )


async def transition_machine(
    db: AsyncSession,
    machine_id: str,
    to_state: str,
    expected_from: Collection[str],
    *,
    expected_generation: int | None = None,
    reason: str | None = None,
    session_id: str | None | _Keep = KEEP,
) -> TransitionResult:
    """Move a machine to ``to_state`` if it is in one of ``expected_from``
    and, when given, has ``expected_generation``.

    Evaluated against the database under a row lock, not against any copy
    of the machine the session holds. Returns the new generation on success;
    a guard that does not hold returns ``applied=False`` and never raises.
    Unknown state names raise ValueError (a programming error, not a guard).

    ``session_id``, when given (``None`` clears it), sets the machine's
    session link in the same guarded write, so it changes only if the
    transition applies.

    Entering ``destroyed`` goes through ``finalize_destroyed``.
    """
    expected = _check_states(to_state, expected_from)
    if to_state == states.DESTROYED:
        raise ValueError("use finalize_destroyed to move a machine to destroyed")
    return await _guarded_transition(
        db, machine_id, to_state, expected, expected_generation, reason, session_id
    )


async def finalize_destroyed(
    db: AsyncSession,
    machine_id: str,
    expected_from: Collection[str],
    *,
    expected_generation: int | None = None,
    reason: str | None = None,
    session_id: str | None | _Keep = KEEP,
) -> TransitionResult:
    """Move a machine to ``destroyed``: closes its running time, sets
    ``destroyed_at`` and computes ``cost_cents`` from ``total_hot_seconds``
    and ``settings.hourly_rate``. Guarded like ``transition_machine``,
    including ``session_id``."""
    expected = _check_states(states.DESTROYED, expected_from)
    return await _guarded_transition(
        db,
        machine_id,
        states.DESTROYED,
        expected,
        expected_generation,
        reason,
        session_id,
    )


async def _claim(
    db: AsyncSession,
    where: list[Any],
    order_by: list[Any],
    to_state: str,
    reason: str,
    session_id: str | None | _Keep = KEEP,
) -> ClaimedMachine | None:
    """Lock one matching row, skipping rows other transactions hold, and
    move it to ``to_state``.

    SQLite has no row locks and compiles FOR UPDATE away; the guarded UPDATE
    still refuses a row that changed after the read.
    """
    stmt = (
        _guard_select(*where)
        .order_by(*order_by)
        .limit(1)
        .with_for_update(skip_locked=True)
    )
    row = (await db.execute(stmt)).one_or_none()
    if row is None:
        return None
    result = await _apply_transition(db, row, to_state, reason, session_id)
    if not result.applied:
        return None
    machine = await _load_machine(db, row.id)
    assert machine is not None
    return ClaimedMachine(machine, result.generation)


async def claim_hot_machine(
    db: AsyncSession,
    *,
    to_state: str = states.ASSIGNED,
    exclude: Collection[str] = (),
    reason: str = "session_claim",
    session_id: str | None | _Keep = KEEP,
) -> ClaimedMachine | None:
    """Claim a hot machine: ``hot → to_state`` (``assigned`` by default).

    Session creation claims ``hot → starting``: the machine is in flight
    while Fly is asked whether it is really started, and moves on to
    ``assigned`` only if it is. ``exclude`` lists machine IDs not to return,
    such as ones already tried. ``session_id``, when given, links the
    machine to that session in the same guarded write as the claim.
    """
    _check_states(to_state, {states.HOT})
    where = [Machine.pool == states.HOT]
    if exclude:
        where.append(Machine.id.notin_(list(exclude)))
    return await _claim(db, where, [], to_state, reason, session_id)


async def claim_cold_machine(
    db: AsyncSession,
    exclude: Collection[str] = (),
    *,
    reason: str = "start",
) -> ClaimedMachine | None:
    """Claim a cold machine to start it: ``cold → starting``.

    ``exclude`` lists machine IDs not to return, such as ones already tried.
    """
    where = [Machine.pool == states.COLD]
    if exclude:
        where.append(Machine.id.notin_(list(exclude)))
    return await _claim(db, where, [], states.STARTING, reason)


async def pop_destroy_queue(
    db: AsyncSession, *, reason: str = "destroy_processor"
) -> ClaimedMachine | None:
    """Claim the machine that has waited longest in ``destroy_queue``:
    ``destroy_queue → destroying``. Rows with no ``state_changed_at`` (written
    before it existed) come first.

    The caller marks it ``destroyed`` (``finalize_destroyed``) only after the
    Fly API confirms deletion.
    """
    return await _claim(
        db,
        [Machine.pool == states.DESTROY_QUEUE],
        [Machine.state_changed_at.asc().nulls_first(), Machine.id],
        states.DESTROYING,
        reason,
    )


# --- Machine operations ---


async def get_machine(db: AsyncSession, machine_id: str) -> Machine | None:
    result = await db.execute(select(Machine).where(Machine.id == machine_id))
    return result.scalar_one_or_none()


async def list_machines(
    db: AsyncSession,
    pool: str | None = None,
    include_destroying: bool = False,
) -> list[Machine]:
    if pool:
        stmt = select(Machine).where(Machine.pool == pool)
    else:
        excluded = ["destroyed"]
        if not include_destroying:
            excluded.append("destroying")
        stmt = select(Machine).where(Machine.pool.notin_(excluded))
    stmt = stmt.order_by(Machine.created_at.desc())
    result = await db.execute(stmt)
    return list(result.scalars().all())


async def create_machine_record(
    db: AsyncSession,
    machine_id: str,
    fly_app: str,
    region: str,
    size: str,
    image: str,
    ip: str | None = None,
    pool: str = "cold",
) -> Machine:
    """Insert a machine row in ``pool``, generation 0, stamped with the
    database clock. Entering a running state starts its running time."""
    if pool not in states.ALL:
        raise ValueError(f"unknown machine state: {pool!r}")
    now = await db_utc_now(db)
    machine = Machine(
        id=machine_id,
        fly_app=fly_app,
        region=region,
        size=size,
        image=image,
        ip=ip,
        pool=pool,
        generation=0,
        state_changed_at=now,
        hot_since=now if pool in states.RUNNING else None,
    )
    db.add(machine)
    await db.flush()
    return machine


async def insert_machine_if_absent(
    db: AsyncSession,
    machine_id: str,
    fly_app: str,
    region: str,
    size: str,
    image: str,
    ip: str | None = None,
    pool: str = "cold",
) -> bool:
    """Insert a machine row like ``create_machine_record``, unless a row with
    this ID exists. Returns whether it inserted.

    A row with the same ID that another transaction has inserted but not yet
    committed makes this wait (bounded by ``set_lock_timeout``) and then do
    nothing if that transaction commits. A conflict never aborts the
    caller's transaction.
    """
    if pool not in states.ALL:
        raise ValueError(f"unknown machine state: {pool!r}")
    dialect_insert = (
        postgresql.insert if _dialect(db) == "postgresql" else sqlite.insert
    )
    now = await db_utc_now(db)
    stmt = (
        dialect_insert(Machine)
        .values(
            id=machine_id,
            fly_app=fly_app,
            region=region,
            size=size,
            image=image,
            ip=ip,
            pool=pool,
            generation=0,
            state_changed_at=now,
            hot_since=now if pool in states.RUNNING else None,
        )
        .on_conflict_do_nothing(index_elements=[Machine.id])
        .returning(Machine.id)
    )
    return (await db.execute(stmt)).scalar_one_or_none() is not None


async def read_machine_state(
    db: AsyncSession, machine_id: str
) -> tuple[str, int] | None:
    """The committed state and generation of a machine, without locking it.
    None when there is no such row."""
    row = (
        await db.execute(
            select(Machine.pool, Machine.generation).where(Machine.id == machine_id)
        )
    ).one_or_none()
    return (row.pool, row.generation) if row else None


async def read_machine_ip(db: AsyncSession, machine_id: str) -> str | None:
    """The private address a machine's row holds, without locking it. None
    when there is no such row; may be empty when Fly gave none."""
    return (
        await db.execute(select(Machine.ip).where(Machine.id == machine_id))
    ).scalar_one_or_none()


async def wait_for_machine_writers(db: AsyncSession, machine_id: str) -> None:
    """Return once no other transaction holds the machine's row for a write
    (``FOR SHARE``, under the transaction's lock timeout). Every transaction
    that assigns a machine to a session writes its row, so once this returns,
    any such transaction that was in flight has committed or rolled back for
    good. Locks only this row, and only until the transaction ends: end it
    at once. SQLite has no row locks; there it only reads."""
    await db.execute(
        select(Machine.id).where(Machine.id == machine_id).with_for_update(read=True)
    )


async def last_transition(
    db: AsyncSession, machine_id: str
) -> tuple[str, str, str | None] | None:
    """The machine's latest logged state change, as ``(from_state,
    to_state, reason)``, or None when none is logged."""
    row = (
        await db.execute(
            select(
                MachineStateTransition.from_state,
                MachineStateTransition.to_state,
                MachineStateTransition.reason,
            )
            .where(MachineStateTransition.machine_id == machine_id)
            .order_by(MachineStateTransition.id.desc())
            .limit(1)
        )
    ).one_or_none()
    return (row.from_state, row.to_state, row.reason) if row else None


class MachineBinding(NamedTuple):
    """A machine's committed state, generation and session link."""

    pool: str
    generation: int
    session_id: str | None


async def read_machine_binding(
    db: AsyncSession, machine_id: str
) -> MachineBinding | None:
    """The committed state, generation and session link of a machine,
    without locking it. None when there is no such row.

    The link changes only in the same write as a transition, which bumps the
    generation, so a write guarded on this generation applies only while the
    link is still the one read here.
    """
    row = (
        await db.execute(
            select(Machine.pool, Machine.generation, Machine.session_id).where(
                Machine.id == machine_id
            )
        )
    ).one_or_none()
    return MachineBinding(*row) if row else None


async def read_claim(
    db: AsyncSession, machine_id: str
) -> tuple[str, int, datetime | None, datetime] | None:
    """The committed state, generation and ``state_changed_at`` of a
    machine, and the database clock, without locking the row. None when
    there is no such row.

    The clock is read in the same statement as the row, so time spent
    waiting to read the row is not hidden from the claim's age."""
    row = (
        await db.execute(
            select(
                Machine.pool,
                Machine.generation,
                Machine.state_changed_at,
                utc_now().label("now"),
            ).where(Machine.id == machine_id)
        )
    ).one_or_none()
    if row is None:
        return None
    return row.pool, row.generation, row.state_changed_at, row.now


async def stopping_since(
    db: AsyncSession, machine_ids: Collection[str]
) -> dict[str, datetime]:
    """When each machine's current stop began, from the transition log.

    That is the latest entry into ``stopping`` from another state; a retry
    (``stopping → stopping``) does not count. With no such entry (rows
    written before the log was complete) it is the earliest retry record,
    the oldest evidence of the stop. Machines with neither are left out.
    """
    if not machine_ids:
        return {}
    t = MachineStateTransition
    is_retry = t.from_state == states.STOPPING
    rows = await db.execute(
        select(
            t.machine_id,
            func.max(case((~is_retry, t.created_at))),
            func.min(case((is_retry, t.created_at))),
        )
        .where(
            t.machine_id.in_(list(machine_ids)),
            t.to_state == states.STOPPING,
        )
        .group_by(t.machine_id)
    )
    since = {}
    for machine_id, entered, first_retry in rows.all():
        at = entered or first_retry
        if at is not None:
            since[machine_id] = at
    return since


async def count_machines_by_pool(db: AsyncSession) -> dict[str, int]:
    """Machines per state, every state except ``destroyed``."""
    stmt = (
        select(Machine.pool, func.count(Machine.id))
        .where(Machine.pool != states.DESTROYED)
        .group_by(Machine.pool)
    )
    result = await db.execute(stmt)
    return dict(result.all())


# --- Session operations ---


async def create_session_record(
    db: AsyncSession,
    session_id: str,
    machine_id: str | None = None,
    api_key: str | None = None,
    ttl: int = 600,
) -> Session:
    session = Session(
        id=session_id,
        machine_id=machine_id,
        api_key=api_key,
        ttl=ttl,
        status="pending",
    )
    db.add(session)
    await db.flush()
    return session


async def get_session(db: AsyncSession, session_id: str) -> Session | None:
    result = await db.execute(select(Session).where(Session.id == session_id))
    return result.scalar_one_or_none()


async def lock_session(
    db: AsyncSession, session_id: str, *, skip_locked: bool = False
) -> Session | None:
    """Lock a session row (FOR UPDATE on Postgres) and return it as the
    database holds it, overwriting any copy the session already has.

    With ``skip_locked`` a row another transaction holds is not waited for:
    the result is None, as for a missing row.

    Lock order: take this before locking the session's machine.
    """
    result = await db.execute(
        select(Session)
        .where(Session.id == session_id)
        .with_for_update(skip_locked=skip_locked)
        .execution_options(populate_existing=True)
    )
    return result.scalar_one_or_none()


async def lock_session_shared(db: AsyncSession, session_id: str) -> Session | None:
    """Lock a session row shared (FOR SHARE on Postgres) and return it as the
    database holds it. Waits for a transaction holding it exclusively (an
    extend or a release) to end; bound the wait with ``set_lock_timeout``."""
    result = await db.execute(
        select(Session)
        .where(Session.id == session_id)
        .with_for_update(read=True)
        .execution_options(populate_existing=True)
    )
    return result.scalar_one_or_none()


async def list_sessions(
    db: AsyncSession, status: str | None = None, limit: int = 100
) -> list[Session]:
    stmt = select(Session)
    if status:
        stmt = stmt.where(Session.status == status)
    stmt = stmt.order_by(Session.created_at.desc()).limit(limit)
    result = await db.execute(stmt)
    return list(result.scalars().all())


async def insert_live_session(
    db: AsyncSession,
    session_id: str,
    machine_id: str,
    *,
    api_key: str | None,
    ttl: int,
    websocket_url: str,
    viewer_url: str,
    proxy_url: str,
) -> Session:
    """Insert a ``live`` session bound to ``machine_id``, stamped with the
    database clock: it starts now and expires ``ttl`` seconds later.

    The caller links the machine to it in the same transaction, through a
    guarded transition with ``session_id=``.
    """
    now = await db_utc_now(db)
    session = Session(
        id=session_id,
        machine_id=machine_id,
        api_key=api_key,
        ttl=ttl,
        status="live",
        created_at=now,
        started_at=now,
        expires_at=now + timedelta(seconds=ttl),
        websocket_url=websocket_url,
        viewer_url=viewer_url,
        proxy_url=proxy_url,
    )
    db.add(session)
    await db.flush()
    return session


async def end_session(
    db: AsyncSession, session_id: str, status: str, reason: str
) -> bool:
    """End a session if it is still ``live``: set ``status``,
    ``released_at`` (database clock) and ``release_reason``. Returns whether
    it was live. Lock it first (``lock_session``) when the decision to end it
    depends on what it holds."""
    result = await db.execute(
        update(Session)
        .where(Session.id == session_id, Session.status == "live")
        .values(status=status, released_at=utc_now(), release_reason=reason)
        .returning(Session.id)
        .execution_options(synchronize_session=False)
    )
    ended = result.scalar_one_or_none() is not None
    if ended and identity_key(Session, session_id) in db.identity_map:
        await db.execute(
            select(Session)
            .where(Session.id == session_id)
            .execution_options(populate_existing=True)
        )
    return ended


def is_expired(session: Session, now: datetime) -> bool:
    """Whether a session is past its ``expires_at`` at ``now`` (database
    clock). Expiry is final at that instant. A session with no
    ``expires_at`` never expires."""
    return session.expires_at is not None and session.expires_at <= now


async def unbound_live_session_ids(db: AsyncSession) -> list[str]:
    """IDs of live sessions whose machine is missing, not ``assigned``, or
    linked to no session or another one. Reads without locking: whoever ends
    one must lock it and check again."""
    return list(
        await db.scalars(
            select(Session.id)
            .outerjoin(Machine, Machine.id == Session.machine_id)
            .where(
                Session.status == "live",
                or_(
                    Machine.id.is_(None),
                    Machine.pool != states.ASSIGNED,
                    Machine.session_id.is_(None),
                    Machine.session_id != Session.id,
                ),
            )
            .order_by(Session.id)
        )
    )


async def is_exactly_bound(db: AsyncSession, session: Session) -> bool:
    """Whether the session's machine is ``assigned`` and linked to exactly
    this session. A live session is always committed together with that
    binding and ended together with it, so a live session without it can
    never be routed and is ended (``dead_watcher.sweep_unbound_sessions``)."""
    if not session.machine_id:
        return False
    binding = await read_machine_binding(db, session.machine_id)
    return (
        binding is not None
        and binding.pool == states.ASSIGNED
        and binding.session_id == session.id
    )


async def expired_session_ids(db: AsyncSession) -> list[str]:
    """IDs of live sessions past ``expires_at`` by the database clock,
    oldest expiry first. Reads without locking: whoever acts on one must
    lock it and check again."""
    return list(
        await db.scalars(
            select(Session.id)
            .where(Session.status == "live", Session.expires_at <= utc_now())
            .order_by(Session.expires_at, Session.id)
        )
    )


async def end_live_sessions(db: AsyncSession, status: str, reason: str) -> list[str]:
    """End every live session (no row limit): lock them all, in ID order,
    then set ``status``, ``released_at`` (database clock) and
    ``release_reason``. Returns the IDs ended.

    Locks sessions only. A caller that also locks machines must call this
    first (lock order: pool configuration, sessions, machines).
    """
    ids = list(
        await db.scalars(
            select(Session.id)
            .where(Session.status == "live")
            .order_by(Session.id)
            .with_for_update()
        )
    )
    if ids:
        await db.execute(
            update(Session)
            .where(Session.id.in_(ids))
            .values(status=status, released_at=utc_now(), release_reason=reason)
            .execution_options(synchronize_session="fetch")
        )
    return ids


async def update_session_status(
    db: AsyncSession,
    session_id: str,
    status: str,
    release_reason: str | None = None,
) -> Session | None:
    session = await get_session(db, session_id)
    if session:
        session.status = status
        if status == "released" or status == "expired" or status == "lost":
            session.released_at = datetime.utcnow()
        if release_reason:
            session.release_reason = release_reason
        await db.flush()
    return session


async def create_session_extension(
    db: AsyncSession,
    session_id: str,
    extended_by: int,
    old_expires_at: datetime,
    new_expires_at: datetime,
) -> SessionExtension:
    ext = SessionExtension(
        session_id=session_id,
        extended_by=extended_by,
        old_expires_at=old_expires_at,
        new_expires_at=new_expires_at,
    )
    db.add(ext)
    await db.flush()
    return ext


# --- State transitions ---


async def record_state_transition(
    db: AsyncSession,
    machine_id: str,
    from_state: str,
    to_state: str,
    reason: str | None = None,
    created_at: datetime | None = None,
) -> None:
    """Log a state change. ``created_at`` defaults to the column default."""
    transition = MachineStateTransition(
        machine_id=machine_id,
        from_state=from_state,
        to_state=to_state,
        reason=reason,
    )
    if created_at is not None:
        transition.created_at = created_at
    db.add(transition)
    await db.flush()


# --- Pool events ---


async def record_pool_event(
    db: AsyncSession,
    event_type: str,
    machine_id: str | None = None,
    session_id: str | None = None,
    details: str | None = None,
) -> None:
    event = PoolEvent(
        event_type=event_type,
        machine_id=machine_id,
        session_id=session_id,
        details=details,
    )
    db.add(event)
    await db.flush()


async def list_pool_events(
    db: AsyncSession, limit: int = 100
) -> list[PoolEvent]:
    stmt = select(PoolEvent).order_by(PoolEvent.created_at.desc()).limit(limit)
    result = await db.execute(stmt)
    return list(result.scalars().all())


# --- Boot time metrics ---


async def record_boot_metric(
    db: AsyncSession,
    machine_id: str,
    region: str,
    start_requested_at: datetime,
    started_at: datetime | None = None,
    health_ok_at: datetime | None = None,
    total_ms: int | None = None,
) -> None:
    metric = BootTimeMetric(
        machine_id=machine_id,
        region=region,
        start_requested_at=start_requested_at,
        started_at=started_at,
        health_ok_at=health_ok_at,
        total_ms=total_ms,
    )
    db.add(metric)
    await db.flush()


async def get_boot_metrics(
    db: AsyncSession, limit: int = 100
) -> list[BootTimeMetric]:
    stmt = (
        select(BootTimeMetric)
        .order_by(BootTimeMetric.created_at.desc())
        .limit(limit)
    )
    result = await db.execute(stmt)
    return list(result.scalars().all())


# --- Pool config ---


async def get_pool_config(db: AsyncSession) -> PoolConfig | None:
    result = await db.execute(
        select(PoolConfig)
        .where(PoolConfig.id == 1)
        .execution_options(populate_existing=True)
    )
    return result.scalar_one_or_none()


async def lock_pool_config(db: AsyncSession) -> PoolConfig:
    """Lock the pool configuration row (FOR UPDATE on Postgres) and return it
    as the database holds it.

    The row (id 1) is created by migration 0002 and always exists; its
    absence means the schema was not migrated, and raises.

    Lock order: take this before any session or machine row.
    """
    result = await db.execute(
        select(PoolConfig)
        .where(PoolConfig.id == 1)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    config = result.scalar_one_or_none()
    if config is None:
        raise RuntimeError(
            "pool_config row 1 is missing; run the migrations (python -m app.db.migrate)"
        )
    return config


async def lock_pool_config_shared(db: AsyncSession) -> PoolConfig:
    """Lock the pool configuration row shared (FOR SHARE on Postgres; SQLite
    has no row locks) and return it as the database holds it.

    Allocations take it: any number of them can hold it at once, and pool
    stop, which takes it exclusively (``lock_pool_config``), waits for all of
    them to end and makes later ones wait for it. Bound the wait with
    ``set_lock_timeout``.

    Like ``lock_pool_config``, raises if the row is missing: migration 0002
    creates it, so its absence is bad data, and an allocation must not go
    ahead where pool stop could not run.

    Lock order: take this before any session or machine row.
    """
    result = await db.execute(
        select(PoolConfig)
        .where(PoolConfig.id == 1)
        .with_for_update(read=True)
        .execution_options(populate_existing=True)
    )
    config = result.scalar_one_or_none()
    if config is None:
        raise RuntimeError(
            "pool_config row 1 is missing; run the migrations (python -m app.db.migrate)"
        )
    return config


async def allocation_paused(db: AsyncSession) -> bool:
    """Take the shared lock on the pool configuration row and read the pause
    flag under it. A transaction that adds a session or a machine row calls
    this first and adds nothing if it returns True; holding the lock until
    it commits is what serialises it with pool stop. Reading the flag
    without the lock is not enough: an allocation could read the old value
    while pool stop is mid-transaction and commit a row pool stop never
    saw."""
    return (await lock_pool_config_shared(db)).paused


async def upsert_pool_config(db: AsyncSession, **kwargs) -> PoolConfig:
    """Update the pool configuration row under its lock. The row always
    exists (see ``lock_pool_config``); nothing is inserted."""
    config = await lock_pool_config(db)
    for k, v in kwargs.items():
        if hasattr(config, k):
            setattr(config, k, v)
    await db.flush()
    return config


# --- Worker leases ---
#
# A lease row never takes part in a transaction that touches ``pool_config``,
# a session or a machine: the statements below run in short transactions of
# their own (``app.workers.leader``), so they add nothing to the lock order.


async def acquire_lease(
    db: AsyncSession, name: str, holder: str, seconds: int
) -> bool:
    """Take or renew the lease ``name`` for ``holder`` in one statement, and
    return whether ``holder`` holds it once the statement has run.

    The row is inserted if absent, or updated if it has expired or is
    already ``holder``'s; either way it then expires ``seconds`` from now.
    Every comparison and the new expiry use the database clock. A row
    another holder has and that has not expired is left alone, and the
    statement returns no row: that is the answer "not held", read from the
    statement itself.

    On Postgres a concurrent contender waits for this transaction (bounded
    by ``set_lock_timeout``) and then sees its committed row, so at most one
    of them holds the lease. The caller must commit for a renewal to count:
    until then the row is unchanged for everyone else.
    """
    dialect_insert = (
        postgresql.insert if _dialect(db) == "postgresql" else sqlite.insert
    )
    stmt = dialect_insert(WorkerLease).values(
        name=name, holder=holder, expires_at=utc_now_plus(literal(int(seconds)))
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[WorkerLease.name],
        set_={"holder": stmt.excluded.holder, "expires_at": stmt.excluded.expires_at},
        where=or_(
            WorkerLease.expires_at <= utc_now(),
            WorkerLease.holder == stmt.excluded.holder,
        ),
    ).returning(WorkerLease.holder)
    return (await db.execute(stmt)).scalar_one_or_none() == holder


async def release_lease(db: AsyncSession, name: str, holder: str) -> bool:
    """Delete the lease row ``name`` only if ``holder`` holds it. Returns
    whether a row was deleted. A process that has already lost the lease
    deletes nothing, so it cannot release another holder's. The caller must
    commit."""
    result = await db.execute(
        delete(WorkerLease).where(
            WorkerLease.name == name, WorkerLease.holder == holder
        )
    )
    return result.rowcount == 1


async def read_lease(db: AsyncSession, name: str) -> tuple[str, datetime] | None:
    """The lease row ``name`` as committed: its holder and ``expires_at``
    (database clock), or None when there is no row. Expired rows are
    returned as they are."""
    row = (
        await db.execute(
            select(WorkerLease.holder, WorkerLease.expires_at).where(
                WorkerLease.name == name
            )
        )
    ).one_or_none()
    return (row.holder, row.expires_at) if row else None
