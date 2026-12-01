"""Dead watcher: reconciles the database with the Fly Machines API every 15s.

One pass:

1. Snapshot every machine row that is not ``destroyed`` (ID, state,
   generation, ``state_changed_at``, session link) and the database clock,
   in one short transaction.
2. List the machines on Fly, with no transaction open.
3. Destroy orphans: ``browser-*`` machines on Fly with no row in the
   snapshot, older than ``ORPHAN_GRACE_SECONDS``, whose row a fresh read
   still does not find (a ``destroyed`` row does not count).
4. Decide a repair for each snapshot row from the reconcile table in
   ``decide``, and apply each one in its own short transaction.

Rules every repair follows:

* **Deadline.** Rows in an in-flight state (``states.IN_FLIGHT``) belong to
  whoever moved them there until ``state_changed_at`` is
  ``DEADLINE_SECONDS`` old; a null ``state_changed_at`` counts as old.
  Stable states are handled at once.
* **Claim before acting.** Every write is guarded on the state and
  generation in the snapshot, so a machine that moved on since is skipped.
  A repair that calls Fly first commits a claim (the move to ``stopping``)
  and calls Fly only if that claim applied, after the commit.
* **One transaction per repair.** It locks the machine's session (if the
  snapshot links one) before the machine, ends that session as ``lost``
  only if it is still live and bound to this machine, and only if the
  machine's move applied. The machine's session link is cleared in the same
  write as its move.
* **No guessing.** A Fly call that fails leaves the row in its in-flight
  state; the next pass past the deadline decides from what Fly reports.
"""

import asyncio
import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import states
from app.db.engine import async_session_factory
from app.db.models import Machine
from app.db.operations import (
    db_utc_now,
    finalize_destroyed,
    lock_session,
    record_pool_event,
    transition_machine,
    update_session_status,
)
from app.services.machine_service import MachineService

logger = logging.getLogger(__name__)

INTERVAL_SECONDS = 15

# How long a row may stay in an in-flight state before the watcher takes it
# over: a 30s start request and a 35s wait, plus margin.
DEADLINE_SECONDS = 90

# Fly machines younger than this with no row are left alone: the replenisher
# inserts a machine's row only after Fly has created it.
ORPHAN_GRACE_SECONDS = 60

ORPHAN_NAME_PREFIX = "browser-"

SessionFactory = Callable[[], AsyncSession]


@dataclass(frozen=True)
class MachineSnapshot:
    """What the watcher read about one machine row, as plain values."""

    id: str
    pool: str
    generation: int
    state_changed_at: datetime | None
    session_id: str | None


# Repair actions.
MOVE = "move"  # database only: transition to ``to_state``
FINALIZE = "finalize"  # database only: ``destroyed`` with cost
STOP = "stop"  # claim to ``stopping``, commit, then ask Fly to stop


@dataclass(frozen=True)
class Repair:
    action: str
    reason: str
    to_state: str | None = None
    # Why the machine's live session, if it has one, ends as lost.
    session_reason: str = "machine_lost"
    event: str | None = None
    details: str | None = None


# --- Deciding ---


def past_deadline(snapshot: MachineSnapshot, now: datetime) -> bool:
    """Whether an in-flight row is old enough for the watcher to act on.
    ``now`` and ``state_changed_at`` both come from the database clock."""
    if snapshot.state_changed_at is None:
        return True
    return (now - snapshot.state_changed_at).total_seconds() >= DEADLINE_SECONDS


def _health_critical(fly: dict) -> bool:
    return any(c.get("status") == "critical" for c in fly.get("checks") or [])


def decide(
    snapshot: MachineSnapshot, fly: dict | None, now: datetime
) -> Repair | None:
    """The reconcile table: what to do with one row, given what Fly reports
    for it (``None`` when Fly does not list it). Returns None to leave it.

    A Fly state of ``destroyed`` counts as missing.
    """
    pool = snapshot.pool
    if pool in states.IN_FLIGHT and not past_deadline(snapshot, now):
        return None

    fly_state = fly.get("state", "") if fly is not None else None
    gone = fly is None or fly_state == "destroyed"
    seen = "missing" if fly is None else fly_state

    def lost() -> Repair:
        return Repair(
            FINALIZE,
            "missing_from_fly_api" if fly is None else "destroyed_on_fly",
            session_reason=(
                "machine_disappeared" if fly is None else "machine_destroyed"
            ),
            event="machine_lost",
            details=f"Machine {seen} on Fly (was {pool})",
        )

    def reconciled(to_state: str, reason: str = "dead_watcher_reconcile") -> Repair:
        return Repair(
            MOVE,
            reason,
            to_state=to_state,
            event="machine_state_reconciled",
            details=f"{pool}->{to_state} (Fly says {seen})",
        )

    if pool == states.PROVISIONING:
        # Recreating is cheaper than finishing a half-set-up machine.
        return reconciled(states.DESTROY_QUEUE, "provisioning_timeout")

    if pool == states.STARTING:
        if gone:
            return lost()
        if fly_state == "started":
            return reconciled(states.HOT)
        if fly_state == "stopped":
            return reconciled(states.COLD)
        return reconciled(states.DESTROY_QUEUE, f"start_stuck: fly={fly_state}")

    if pool == states.STOPPING:
        if gone:
            return lost()
        if fly_state == "stopped":
            return reconciled(states.COLD)
        if fly_state == "started":
            # The stop did not take: send it again. The claim gives the row a
            # fresh timestamp, so the next attempt waits a full deadline.
            return Repair(
                STOP,
                "retry_stop",
                event="machine_stop_retried",
                details="stopping in DB, started on Fly",
            )
        # Not in the table (Fly stopping, created, ...): leave it.
        logger.warning(
            f"Machine {snapshot.id} is past its deadline in stopping "
            f"and Fly says {fly_state}; leaving it"
        )
        return None

    if pool == states.DESTROYING:
        if gone:
            return Repair(
                FINALIZE,
                "confirmed_destroyed",
                event="machine_destroyed",
                details=f"Fly says {seen}; finalised by the dead watcher",
            )
        # The delete failed or its outcome was never written. Requeueing
        # gives a fresh timestamp, which puts it at the back of the queue.
        return reconciled(states.DESTROY_QUEUE, "retry_destroy")

    if pool == states.DESTROY_QUEUE:
        if gone:
            return Repair(
                FINALIZE,
                "confirmed_destroyed",
                event="machine_destroyed",
                details=f"Fly says {seen}; finalised by the dead watcher",
            )
        return None

    if pool == states.COLD:
        if gone:
            return lost()
        if fly_state == "started":
            # Billing leak. cold means confirmed stopped, so no grace.
            return Repair(
                STOP,
                "billing_leak",
                event="billing_leak_stopped",
                details="cold in DB but started on Fly, stopping",
            )
        return None

    if pool == states.HOT:
        if gone:
            return lost()
        if fly_state == "stopped":
            return reconciled(states.COLD)
        if fly_state == "stopping":
            return reconciled(states.STOPPING)
        if _health_critical(fly):
            return Repair(
                MOVE,
                "health_check_failed",
                to_state=states.DESTROY_QUEUE,
                event="machine_unhealthy",
                details="Health checks critical",
            )
        return None

    if pool == states.ASSIGNED:
        if gone:
            return lost()
        if fly_state in ("stopped", "stopping"):
            # cold only on a confirmed stop; a stopping machine stays
            # stopping until Fly reports it stopped.
            to_state = states.COLD if fly_state == "stopped" else states.STOPPING
            return Repair(
                MOVE,
                f"unexpected_{fly_state}",
                to_state=to_state,
                session_reason=f"machine_{fly_state}",
                event="machine_unexpected_state",
                details=f"expected=assigned, actual={fly_state}",
            )
        if _health_critical(fly):
            return Repair(
                MOVE,
                "health_check_failed",
                to_state=states.DESTROY_QUEUE,
                session_reason="health_check_failed",
                event="machine_unhealthy",
                details="Health checks critical",
            )
        return None

    return None


# --- Applying ---


def _target(repair: Repair) -> str:
    """The state a repair moves the machine to."""
    if repair.action == FINALIZE:
        return states.DESTROYED
    if repair.action == STOP:
        return states.STOPPING
    return repair.to_state


async def _commit_repair(
    db: AsyncSession, snapshot: MachineSnapshot, repair: Repair
) -> bool:
    """Write one repair in ``db``'s transaction. Returns whether the
    machine's move applied; nothing else is written if it did not.

    Lock order: the session row, then the machine row.
    """
    session = None
    if snapshot.session_id:
        session = await lock_session(db, snapshot.session_id)
        if session is not None and not (
            session.status == "live" and session.machine_id == snapshot.id
        ):
            session = None  # no longer this machine's live session

    guard = dict(
        expected_generation=snapshot.generation,
        reason=repair.reason,
        # No watcher move ends in assigned, the only state with a link.
        session_id=None,
    )
    if repair.action == FINALIZE:
        result = await finalize_destroyed(db, snapshot.id, {snapshot.pool}, **guard)
    else:
        result = await transition_machine(
            db, snapshot.id, _target(repair), {snapshot.pool}, **guard
        )
    if not result.applied:
        return False

    if session is not None:
        await update_session_status(db, session.id, "lost", repair.session_reason)
        await record_pool_event(
            db,
            event_type="session_lost",
            machine_id=snapshot.id,
            session_id=session.id,
            details=repair.session_reason,
        )
    if repair.event:
        await record_pool_event(
            db,
            event_type=repair.event,
            machine_id=snapshot.id,
            details=repair.details,
        )
    return True


async def apply_repair(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    snapshot: MachineSnapshot,
    repair: Repair,
) -> bool:
    """Claim and commit the repair in its own transaction; then, for a stop,
    call Fly with no transaction open. Returns whether the claim applied.
    """
    async with session_factory() as db:
        applied = await _commit_repair(db, snapshot, repair)
        if applied:
            await db.commit()
        else:
            # Ends the transaction at once: a refused guard can still hold
            # the row lock it waited for.
            await db.rollback()

    if not applied:
        logger.info(
            f"Machine {snapshot.id} moved on since the snapshot "
            f"({snapshot.pool}, generation {snapshot.generation}); skipped"
        )
        return False

    logger.warning(
        f"Machine {snapshot.id}: {snapshot.pool} -> {_target(repair)} ({repair.reason})"
    )
    if repair.action == STOP:
        try:
            await machine_svc.stop_machine(snapshot.id)
        except Exception as e:
            # The row stays stopping; a later pass decides from Fly.
            logger.error(f"Failed to stop machine {snapshot.id}: {e}")
    return True


# --- Orphans ---


def _created_at(fly: dict) -> datetime | None:
    raw = fly.get("created_at")
    if not raw or not isinstance(raw, str):
        return None
    try:
        created = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if created.tzinfo is None:
        return None  # Fly reports UTC with an offset; anything else is unreadable
    return created


async def _has_live_row(session_factory: SessionFactory, machine_id: str) -> bool:
    """Whether a row that is not ``destroyed`` exists for this machine now."""
    async with session_factory() as db:
        pool = await db.scalar(select(Machine.pool).where(Machine.id == machine_id))
        await db.rollback()
    return pool is not None and pool != states.DESTROYED


async def destroy_orphans(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    fly_machines: Iterable[dict],
    known_ids: set[str],
) -> list[str]:
    """Destroy ``browser-*`` Fly machines with no row. Returns the IDs whose
    delete was sent and succeeded."""
    destroyed = []
    now = datetime.now(timezone.utc)
    for fly in fly_machines:
        machine_id = fly.get("id")
        name = fly.get("name") or ""
        if not machine_id or machine_id in known_ids:
            continue
        if not name.startswith(ORPHAN_NAME_PREFIX):
            continue
        created = _created_at(fly)
        if created is None:
            logger.warning(
                f"Fly machine {machine_id} ({name}) has no readable created_at; "
                f"not treating it as an orphan"
            )
            continue
        if (now - created).total_seconds() < ORPHAN_GRACE_SECONDS:
            continue
        # It may have been inserted since the snapshot.
        if await _has_live_row(session_factory, machine_id):
            continue
        logger.warning(f"Orphan machine {machine_id} ({name}) found on Fly, destroying")
        try:
            await machine_svc.destroy_machine(machine_id)
        except Exception as e:
            logger.error(f"Failed to destroy orphan {machine_id}: {e}")
            continue
        destroyed.append(machine_id)
    return destroyed


# --- One pass ---


async def take_snapshot(
    session_factory: SessionFactory,
) -> tuple[list[MachineSnapshot], datetime]:
    """Every row that is not ``destroyed``, and the database clock, read in
    one short transaction."""
    async with session_factory() as db:
        now = await db_utc_now(db)
        rows = (
            await db.execute(
                select(
                    Machine.id,
                    Machine.pool,
                    Machine.generation,
                    Machine.state_changed_at,
                    Machine.session_id,
                ).where(Machine.pool != states.DESTROYED)
            )
        ).all()
        await db.rollback()
    return [MachineSnapshot(*row) for row in rows], now


async def run_once(
    machine_svc: MachineService, session_factory: SessionFactory | None = None
) -> None:
    """One reconciliation pass. No transaction is open during a Fly call."""
    session_factory = session_factory or async_session_factory

    snapshots, now = await take_snapshot(session_factory)

    try:
        fly_machines = await machine_svc.list_machines()
    except Exception as e:
        logger.error(f"Failed to list machines from Fly API: {e}")
        return
    fly_by_id = {m["id"]: m for m in fly_machines if m.get("id")}

    await destroy_orphans(
        session_factory, machine_svc, fly_machines, {s.id for s in snapshots}
    )

    for snapshot in snapshots:
        try:
            repair = decide(snapshot, fly_by_id.get(snapshot.id), now)
            if repair is not None:
                await apply_repair(session_factory, machine_svc, snapshot, repair)
        except Exception as e:
            logger.error(f"Dead watcher failed on machine {snapshot.id}: {e}")


async def dead_watcher_loop(
    machine_svc: MachineService, session_factory: SessionFactory | None = None
) -> None:
    """Background loop: one pass every ``INTERVAL_SECONDS``.

    ``session_factory`` defaults to the application's
    ``async_session_factory``, looked up at each pass.
    """
    while True:
        try:
            await run_once(machine_svc, session_factory)
        except Exception as e:
            logger.error(f"Dead watcher error: {e}")

        await asyncio.sleep(INTERVAL_SECONDS)
