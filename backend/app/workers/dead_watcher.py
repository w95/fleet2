"""Dead watcher: reconciles the database with the Fly Machines API every 15s.

One pass:

1. Snapshot every machine row that is not ``destroyed`` (ID, state,
   generation, ``state_changed_at``, session link, and for ``stopping`` rows
   when the current stop began) and the database clock, in one short
   transaction.
2. List the machines on Fly, with no transaction open.
3. Adopt orphans: a ``browser-*`` machine on Fly with no row in the
   snapshot, created at least ``ORPHAN_GRACE_SECONDS`` ago, gets a row in
   ``destroy_queue`` (or its ``destroyed`` tombstone row is requeued). The
   destroy processor deletes it. This step makes no Fly call.
4. For each snapshot row, ``decide`` from the list whether it may need a
   repair. The list only nominates: the machine is then read from Fly by ID,
   with no transaction open, and ``decide`` runs again on that answer. Only
   a repair the fresh answer still calls for is applied, in its own short
   transaction.

Rules every repair follows:

* **Deadline.** Rows in an in-flight state (``states.IN_FLIGHT``) belong to
  whoever moved them there until ``state_changed_at`` is
  ``DEADLINE_SECONDS`` old; a null ``state_changed_at`` counts as old.
  Stable states are handled at once.
* **Confirm before acting.** A repair is decided from a fresh read of the
  machine by ID, never from the list alone. A read that fails skips the
  machine for this pass; a 404 means gone.
* **Claim before acting.** Every write is guarded on the state and
  generation in the snapshot, so a machine that moved on since is skipped.
  A repair that calls Fly first commits a claim (the move to ``stopping``),
  then re-checks the claim immediately before the call and calls Fly only
  if it still holds, all within ``phases.FLY_PHASE_SECONDS``. A request Fly
  has already accepted cannot be recalled (see ``app.workers.phases``).
* **One transaction per repair.** It locks the machine's session (if the
  snapshot links one) before the machine, ends that session as ``lost``
  only if it is still live and bound to this machine, and only if the
  machine's move applied. The machine's session link is cleared in the same
  write as its move. Every lock wait is bounded; a repair that runs out is
  skipped for this pass.
* **No guessing.** A Fly call that fails leaves the row in its in-flight
  state; the next pass past the deadline decides from what Fly reports.
  ``stopping`` is bounded in total: after ``STOPPING_LIMIT_SECONDS`` without
  a confirmed stop the machine is queued for destroy.
"""

import asyncio
import logging
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone

from sqlalchemy import select

from app.config import settings
from app.db import states
from app.db.engine import async_session_factory
from app.db.models import Machine
from app.db.operations import (
    db_utc_now,
    finalize_destroyed,
    insert_machine_if_absent,
    is_lock_timeout,
    lock_session,
    read_machine_state,
    record_pool_event,
    record_state_transition,
    set_lock_timeout,
    stopping_since,
    transition_machine,
    update_session_status,
)
from app.services.machine_service import MachineService
from app.workers.phases import FLY_PHASE_SECONDS, SessionFactory, fly_phase

logger = logging.getLogger(__name__)

INTERVAL_SECONDS = 15

# How long a row may stay in an in-flight state before the watcher takes it
# over: a 30s start request and a 35s wait, plus margin.
DEADLINE_SECONDS = 90

# A Fly phase must end well before the deadline lets someone else take the
# row over.
assert FLY_PHASE_SECONDS * 2 <= DEADLINE_SECONDS

# How long a machine may stay stopping in total, across resent stops, before
# it is queued for destroy instead.
STOPPING_LIMIT_SECONDS = 600

# Fly machines younger than this with no row are left alone: the replenisher
# inserts a machine's row only after Fly has created it.
ORPHAN_GRACE_SECONDS = 60

ORPHAN_NAME_PREFIX = "browser-"

# Fly states of a machine that is already going away. Not an orphan to adopt.
_FLY_GOING = frozenset({"destroying", "destroyed"})


@dataclass(frozen=True)
class MachineSnapshot:
    """What the watcher read about one machine row, as plain values."""

    id: str
    pool: str
    generation: int
    state_changed_at: datetime | None
    session_id: str | None
    # For a stopping row: when it last entered stopping from another state
    # (resent stops do not count). None when the log has no such row.
    stopping_since: datetime | None = None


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


def stopping_too_long(snapshot: MachineSnapshot, now: datetime) -> bool:
    """Whether a stopping row has been stopping for ``STOPPING_LIMIT_SECONDS``
    in total. Without a log entry it falls back to ``state_changed_at``; with
    neither it counts as too long, as a null deadline counts as passed."""
    since = snapshot.stopping_since or snapshot.state_changed_at
    if since is None:
        return True
    return (now - since).total_seconds() >= STOPPING_LIMIT_SECONDS


def _health_critical(fly: dict) -> bool:
    return any(c.get("status") == "critical" for c in fly.get("checks") or [])


def decide(
    snapshot: MachineSnapshot, fly: dict | None, now: datetime
) -> Repair | None:
    """The reconcile table: what to do with one row, given what Fly reports
    for it (``None`` when Fly does not have it). Returns None to leave it.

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
        if stopping_too_long(snapshot, now):
            # Not cold: the stop was never confirmed.
            return Repair(
                MOVE,
                "stop_timeout",
                to_state=states.DESTROY_QUEUE,
                event="machine_stop_timed_out",
                details=(
                    f"stopping for over {STOPPING_LIMIT_SECONDS}s, Fly says {seen}"
                ),
            )
        if fly_state == "started":
            # The stop did not take: send it again. The claim gives the row a
            # fresh timestamp, so the next attempt waits a full deadline.
            return Repair(
                STOP,
                "retry_stop",
                event="machine_stop_retried",
                details="stopping in DB, started on Fly",
            )
        # Not in the table (Fly stopping, created, ...): leave it until it
        # resolves or the stopping limit is reached.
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
                session_reason="machine_destroyed",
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
                session_reason="machine_destroyed",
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


async def _commit_repair(db, snapshot: MachineSnapshot, repair: Repair) -> int | None:
    """Write one repair in ``db``'s transaction. Returns the generation the
    machine's move produced, or None if it did not apply, in which case
    nothing else is written.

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
        return None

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
    return result.generation


async def apply_repair(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    snapshot: MachineSnapshot,
    repair: Repair,
) -> bool:
    """Claim and commit the repair in its own transaction; then, for a stop,
    run the Fly phase with no transaction open. Returns whether the claim
    applied.
    """
    try:
        async with session_factory() as db:
            await set_lock_timeout(db)
            generation = await _commit_repair(db, snapshot, repair)
            if generation is not None:
                await db.commit()
            else:
                # Ends the transaction at once: a refused guard can still
                # hold the row lock it waited for.
                await db.rollback()
    except Exception as e:
        if is_lock_timeout(e):
            logger.warning(
                f"Machine {snapshot.id}: lock wait ran out; skipped this pass"
            )
            return False
        raise

    if generation is None:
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
            sent = await fly_phase(
                session_factory,
                snapshot.id,
                states.STOPPING,
                generation,
                lambda: machine_svc.stop_machine(snapshot.id),
            )
        except Exception as e:
            # The row stays stopping; a later pass decides from Fly.
            logger.error(f"Failed to stop machine {snapshot.id}: {e!r}")
        else:
            if not sent:
                logger.warning(
                    f"Machine {snapshot.id} was taken over before the stop "
                    f"was sent; not stopping it"
                )
    return True


async def reconcile(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    snapshot: MachineSnapshot,
    listed: dict | None,
    now: datetime,
) -> bool:
    """Repair one row if the list nominates it and a fresh read by ID
    confirms it. Returns whether a repair was applied."""
    if decide(snapshot, listed, now) is None:
        return False
    try:
        fresh = await machine_svc.find_machine(snapshot.id)
    except Exception as e:
        logger.warning(
            f"Could not read machine {snapshot.id} from Fly ({e!r}); "
            f"skipped this pass"
        )
        return False
    repair = decide(snapshot, fresh, now)
    if repair is None:
        logger.info(
            f"Machine {snapshot.id}: the list was stale "
            f"(listed {(listed or {}).get('state', 'missing')}, "
            f"read {(fresh or {}).get('state', 'missing')}); nothing to do"
        )
        return False
    return await apply_repair(session_factory, machine_svc, snapshot, repair)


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


def _orphan_row(fly: dict) -> dict:
    """Columns for an adopted orphan's row, from Fly's list entry, with the
    settings the replenisher would have used where Fly gives nothing."""
    config = fly.get("config") or {}
    guest = config.get("guest") or {}
    cpu_kind, cpus = guest.get("cpu_kind"), guest.get("cpus")
    return dict(
        machine_id=fly["id"],
        fly_app=settings.fly_browser_app,
        region=fly.get("region") or settings.default_region,
        size=(
            f"{cpu_kind}-cpu-{cpus}x" if cpu_kind and cpus else settings.machine_size
        ),
        image=config.get("image") or "unknown",
        ip=fly.get("private_ip"),
    )


async def adopt_orphan(session_factory: SessionFactory, fly: dict) -> str | None:
    """Give an orphan a ``destroy_queue`` row, in one short transaction.

    Returns "adopted" (row inserted), "revived" (a ``destroyed`` tombstone
    requeued) or None (a row in any other state exists: not an orphan).
    The ID is the primary key, so a registration racing with this conflicts
    instead of slipping through.
    """
    machine_id = fly["id"]
    async with session_factory() as db:
        await set_lock_timeout(db)
        if await insert_machine_if_absent(db, pool=states.DESTROY_QUEUE, **_orphan_row(fly)):
            await record_state_transition(
                db,
                machine_id,
                "orphan",
                states.DESTROY_QUEUE,
                "orphan_adopted",
                created_at=await db_utc_now(db),
            )
            await record_pool_event(
                db,
                event_type="orphan_adopted",
                machine_id=machine_id,
                details=fly.get("name"),
            )
            await db.commit()
            return "adopted"

        found = await read_machine_state(db, machine_id)
        if found is not None and found[0] == states.DESTROYED:
            result = await transition_machine(
                db,
                machine_id,
                states.DESTROY_QUEUE,
                {states.DESTROYED},
                expected_generation=found[1],
                reason="orphan_tombstone_revived",
            )
            if result.applied:
                await record_pool_event(
                    db,
                    event_type="orphan_adopted",
                    machine_id=machine_id,
                    details=f"{fly.get('name')} (destroyed row requeued)",
                )
                await db.commit()
                return "revived"
        await db.rollback()
    return None


async def adopt_orphans(
    session_factory: SessionFactory,
    fly_machines: Iterable[dict],
    known_ids: set[str],
) -> list[str]:
    """Queue ``browser-*`` Fly machines with no row for the destroy
    processor. Makes no Fly call. Returns the IDs adopted or revived."""
    adopted = []
    now = datetime.now(timezone.utc)
    for fly in fly_machines:
        machine_id = fly.get("id")
        name = fly.get("name") or ""
        if not machine_id or machine_id in known_ids:
            continue
        if not name.startswith(ORPHAN_NAME_PREFIX):
            continue
        if fly.get("state") in _FLY_GOING:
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
        try:
            outcome = await adopt_orphan(session_factory, fly)
        except Exception as e:
            if is_lock_timeout(e):
                logger.warning(
                    f"Orphan {machine_id}: lock wait ran out (a registration "
                    f"may be in progress); skipped this pass"
                )
            else:
                logger.error(f"Failed to adopt orphan {machine_id}: {e!r}")
            continue
        if outcome:
            logger.warning(
                f"Orphan machine {machine_id} ({name}) {outcome}; queued for destroy"
            )
            adopted.append(machine_id)
    return adopted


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
        since = await stopping_since(
            db, [row.id for row in rows if row.pool == states.STOPPING]
        )
        await db.rollback()
    return [MachineSnapshot(*row, stopping_since=since.get(row.id)) for row in rows], now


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
    listed = {m["id"]: m for m in fly_machines if m.get("id")}

    await adopt_orphans(session_factory, fly_machines, {s.id for s in snapshots})

    for snapshot in snapshots:
        try:
            await reconcile(
                session_factory, machine_svc, snapshot, listed.get(snapshot.id), now
            )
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
