"""Dead watcher: reconciles the database with the Fly Machines API every 15s.

One pass:

0. End every live session that its machine is not bound to exactly
   (``sweep_unbound_sessions``): such a session can never be routed, and
   only older code could leave one. Database only; no Fly call.
1. Snapshot every machine row that is not ``destroyed`` (ID, state,
   generation, ``state_changed_at``, session link, and for ``stopping`` rows
   when the current stop began) and the database clock, in one short
   transaction.
2. List the machines on Fly, with no transaction open.
3. Adopt orphans: a ``browser-*`` machine on Fly with no row in the
   snapshot, created at least ``ORPHAN_GRACE_SECONDS`` ago, gets a row in
   ``destroy_queue`` (or its ``destroyed`` tombstone row is requeued), if a
   fresh read by ID confirms it is a live machine that is still an orphan.
   The destroy processor deletes it. This step reads from Fly but never
   asks Fly to change anything.
4. For each snapshot row, ``decide`` from the list whether it may need a
   repair. The list only nominates: the machine is then read from Fly by ID,
   with no transaction open, and ``decide`` runs again on that answer. Only
   a repair the fresh answer still calls for is applied, in its own short
   transaction.
5. Probe assigned browsers (``probe_assigned``), last, once every repair of
   the pass has finished, so it never delays one of this pass (every later
   pass starts later by the step's duration): each ``assigned`` row whose
   machine the list reports ``started`` and that step 4 looked at and left
   as it was gets one look of the slower readiness probe
   (``MachineService.assigned_browser_ready``). Three not-ready
   answers in a row for the same assignment, the first and the latest at
   least ``NOT_READY_SPAN_SECONDS`` apart, end its session as ``lost``
   (``browser_not_ready``) and queue the machine for destroy
   (``assigned_not_ready``). The looks are bounded as a whole
   (``ASSIGNED_PROBE_STEP_SECONDS``); ``ASSIGNED_PROBE_ENABLED`` turns the
   step off.

Every read by ID is bounded by ``phases.CONFIRM_READ_SECONDS``, and steps 3
and 4 run at most ``phases.CONFIRM_CONCURRENCY`` machines at a time, so one
slow machine does not hold up the others. Only a 404 means a machine is
gone; a read that fails, runs out of time or returns anything but this
machine with a state skips it for the pass.

Rules every repair follows:

* **Deadline.** Rows in an in-flight state (``states.IN_FLIGHT``) belong to
  whoever moved them there until ``state_changed_at`` is as old as the
  state's deadline (``phases.deadline_for``: ``STARTING_DEADLINE_SECONDS``
  for ``starting``, which covers the browser's boot, ``DEADLINE_SECONDS``
  for the others); a null ``state_changed_at`` counts as old. Stable states
  are handled at once, with one exception:
* **Boot grace.** A critical health check on a ``hot`` or ``assigned``
  machine counts only once Fly last started the machine
  ``BOOT_GRACE_SECONDS`` ago, by Fly's ``start``/``started`` event; only
  when Fly's answer has no such event, once the row has been in its state
  that long (a null ``state_changed_at`` counts as old). A ``starting`` row
  past its deadline that Fly reports started: ``steel_health`` critical
  past the same grace → ``destroy_queue`` (``start_unhealthy``); critical
  inside it → left for the next pass; otherwise readiness probes decide
  (``_confirm_ready``): ready → ``hot``, not ready on two probes →
  ``destroy_queue`` (``start_not_ready``), a probe that cannot be judged →
  skipped for the pass, until ``PROBE_UNAVAILABLE_EXTRA_SECONDS`` past the
  deadline, when ``steel_health`` alone decides. Fly
  reports the check critical while the browser boots, and for up to one
  evaluation after it answers. Starts already wait for that check to pass
  before making a machine ``hot`` or ``assigned``; the grace is the second line of
  defence, for a machine that reached those states another way (a
  ``starting`` row this watcher reconciles) or whose check lags.
* **Confirm before acting.** A repair is decided from a fresh read of the
  machine by ID, never from the list alone. A read that fails skips the
  machine for this pass; a 404 means gone.
* **Claim before acting.** Every write is guarded on the state and
  generation in the snapshot, so a machine that moved on since is skipped.
  A repair that calls Fly first commits a claim (the move to ``stopping``),
  then re-checks the claim immediately before the call and calls Fly only
  if it still holds and is younger than the deadline, within
  ``phases.FLY_PHASE_SECONDS`` and before the claim's deadline. A request Fly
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

Leadership (``app.workers.leader``): the loop runs a pass only while this
process leads, with a check bound to the epoch the pass began in. Within a
pass the check is asked before each step (each unbound session ended, the
snapshot, each queued job before its first read) and immediately before
every Fly call (the list, each read by ID, each stop, each readiness look),
and before each repair and each adoption is written; once it fails, after
any lapse, the pass sends nothing more and writes no new repair. A stop repair whose claim
committed just before leadership ended leaves the row ``stopping`` for the
leader's dead watcher.
"""

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone

from sqlalchemy import select

from app.config import settings
from app.db import states
from app.db.engine import async_session_factory
from app.db.models import Machine
from app.db.operations import (
    db_utc_now,
    end_session,
    is_exactly_bound,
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
    unbound_live_session_ids,
    update_session_status,
)
from app.services.machine_service import ASSIGNED_EXEC_HTTP_SECONDS, MachineService
from app.workers.cycles import DEAD_WATCHER, worker_cycles
from app.workers.phases import (
    BOOT_GRACE_SECONDS,
    BROWSER_HEALTH_PROBE_SECONDS,
    READY_RECHECK_PAUSE_SECONDS,
    LeaderCheck,
    Leadership,
    NotLeader,
    SessionFactory,
    confirm,
    deadline_for,
    fly_phase,
    last_start,
    require_leader,
    run_bounded,
)

logger = logging.getLogger(__name__)

INTERVAL_SECONDS = 15

# ``phases.deadline_for``: how long a row may stay in an in-flight state
# before the watcher takes it over.

# BOOT_GRACE_SECONDS (from phases, 75s): how long after a machine's last
# start on Fly a critical health check is not held against it.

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
    # For a stopping row: when its current stop began, by the transition log
    # (``operations.stopping_since``). None when the log has nothing.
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
    return (now - snapshot.state_changed_at).total_seconds() >= deadline_for(snapshot.pool)


def past_boot_grace(snapshot: MachineSnapshot, fly: dict | None, now: datetime) -> bool:
    """Whether a machine was last started long enough ago
    (``BOOT_GRACE_SECONDS``) that a critical health check counts.

    Timed from Fly's latest ``start``/``started`` event in ``fly`` (Fly's
    clock, against the database clock ``now``): an assignment changes the
    row, not the machine, so a machine hot for an hour whose browser has
    just died gets no fresh grace when a session takes it. Only when Fly's
    answer carries no such event does it fall back to the row's
    ``state_changed_at``; a null one counts as old, as for the deadline."""
    started = last_start(fly)
    if started is not None:
        since = datetime.fromtimestamp(started, timezone.utc).replace(tzinfo=None)
    elif snapshot.state_changed_at is not None:
        since = snapshot.state_changed_at
    else:
        return True
    return (now - since).total_seconds() >= BOOT_GRACE_SECONDS


def stopping_too_long(snapshot: MachineSnapshot, now: datetime) -> bool:
    """Whether a stopping row has been stopping for ``STOPPING_LIMIT_SECONDS``
    in total. Without a log entry it falls back to ``state_changed_at``; with
    neither it counts as too long, as a null deadline counts as passed."""
    since = snapshot.stopping_since or snapshot.state_changed_at
    if since is None:
        return True
    return (now - since).total_seconds() >= STOPPING_LIMIT_SECONDS


def _health_critical(fly: dict) -> bool:
    """Whether Fly reports any critical health check (``steel_health``). Checks in a shape Fly does not document say nothing, so
    they never count as critical."""
    checks = fly.get("checks")
    if not isinstance(checks, list):
        return False
    return any(isinstance(c, dict) and c.get("status") == "critical" for c in checks)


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
            if _health_critical(fly) and not past_boot_grace(snapshot, fly, now):
                # Fly started it again only just (a start sent late): its
                # check may still lag. Left for the next pass.
                return None
            if _health_critical(fly):
                # The browser has had longer than a boot since Fly last
                # started it: a start that gave up waiting for it, or one cut
                # off. Not hot: a hot machine is handed out.
                return Repair(
                    MOVE,
                    "start_unhealthy",
                    to_state=states.DESTROY_QUEUE,
                    event="machine_unhealthy",
                    details="started, health checks critical past the start deadline",
                )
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
        if _health_critical(fly) and past_boot_grace(snapshot, fly, now):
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
        if _health_critical(fly) and past_boot_grace(snapshot, fly, now):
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
    *,
    is_leader: LeaderCheck | None = None,
) -> bool:
    """Claim and commit the repair in its own transaction; then, for a stop,
    run the Fly phase with no transaction open. Returns whether the claim
    applied.

    ``is_leader`` is asked before the repair is written (``NotLeader``,
    nothing written) and, for a stop, again immediately before the Fly call
    (nothing sent; the row stays ``stopping`` and True is returned).
    """
    require_leader(is_leader)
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
                is_leader=is_leader,
            )
        except NotLeader:
            logger.warning(
                f"Machine {snapshot.id}: not the worker leader, so the stop was "
                f"not sent; it stays stopping until the leader's dead watcher "
                f"reconciles it"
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


def _usable_state(fly: dict) -> bool:
    state = fly.get("state")
    return isinstance(state, str) and bool(state)


def nominated(snapshot: MachineSnapshot, listed: dict | None, now: datetime) -> bool:
    """Whether the list gives reason to read this row's machine by ID: the
    table calls for a repair on what the list says, or the list carries the
    machine but no usable state, so only a read can tell. In-flight rows
    inside their deadline are never nominated."""
    if snapshot.pool in states.IN_FLIGHT and not past_deadline(snapshot, now):
        return False
    if listed is not None and not _usable_state(listed):
        return True
    if (
        snapshot.pool in (states.HOT, states.ASSIGNED)
        and listed is not None
        and _health_critical(listed)
        and last_start(listed) is None
    ):
        # The list may leave out events; only a read by ID can time the
        # grace from Fly's last start.
        return True
    return decide(snapshot, listed, now) is not None


async def reconcile(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    snapshot: MachineSnapshot,
    listed: dict | None,
    now: datetime,
    *,
    is_leader: LeaderCheck | None = None,
) -> bool:
    """Repair one row if the list nominates it and a fresh read by ID
    confirms it. Returns whether a repair was applied.

    Only a 404 means gone. A read that fails, runs out of time or returns
    something that is not this machine skips the row for this pass.
    ``NotLeader`` propagates: the read was not made.
    """
    if not nominated(snapshot, listed, now):
        return False
    try:
        fresh = await confirm(machine_svc, snapshot.id, is_leader=is_leader)
    except NotLeader:
        raise
    except Exception as e:
        logger.warning(
            f"Could not read machine {snapshot.id} from Fly ({e!r}); "
            f"skipped this pass"
        )
        return False
    repair = decide(snapshot, fresh, now)
    if (
        repair is not None
        and snapshot.pool == states.STARTING
        and repair.action == MOVE
        and repair.to_state == states.HOT
    ):
        # Fly says started and steel_health is not critical, but Steel
        # answers /v1/health before Chromium is up: hot only if the
        # browser takes a WebSocket now (one probe).
        repair = await _confirm_ready(machine_svc, snapshot, repair, now, is_leader)
        if repair == _SKIPPED:
            logger.warning(
                f"Machine {snapshot.id}: starting past its deadline and started on "
                f"Fly, but its readiness could not be probed; skipped this pass"
            )
            return False
    if repair is None:
        logger.info(
            f"Machine {snapshot.id}: the list was stale "
            f"(listed {(listed or {}).get('state', 'missing')}, "
            f"read {(fresh or {}).get('state', 'missing')}); nothing to do"
        )
        return False
    return await apply_repair(
        session_factory, machine_svc, snapshot, repair, is_leader=is_leader
    )


# READY_RECHECK_PAUSE_SECONDS (from phases): two readiness probes, this far
# apart, must both answer not ready before a ``starting`` row past its
# deadline is queued for destroy as not ready.

# A ``starting`` row the readiness probe cannot judge (exec unavailable) is
# skipped pass after pass, counted as warm and billed. Once it has been
# ``starting`` this much longer than its deadline (300s in all), it is
# decided on ``steel_health`` alone: passing → ``hot`` (``decide`` already
# sends a critical one past the grace to ``start_unhealthy``).
PROBE_UNAVAILABLE_EXTRA_SECONDS = 150

# What ``_confirm_ready`` found when it cannot judge the row.
_SKIPPED = "skipped"


def _probe_unavailable_too_long(snapshot: MachineSnapshot, now: datetime) -> bool:
    """Whether the row has been ``starting`` past its deadline plus
    ``PROBE_UNAVAILABLE_EXTRA_SECONDS``. A null ``state_changed_at`` counts
    as old."""
    if snapshot.state_changed_at is None:
        return True
    age = (now - snapshot.state_changed_at).total_seconds()
    return age >= deadline_for(snapshot.pool) + PROBE_UNAVAILABLE_EXTRA_SECONDS


async def _probe_once(
    machine_svc: MachineService, machine_id: str, is_leader: LeaderCheck | None
) -> bool | None:
    """One readiness probe, bounded and gated on leadership: True ready,
    False not ready, None when it could not be judged (``ReadinessUnknown``,
    a transport error, running out of time). ``NotLeader`` propagates."""
    require_leader(is_leader)
    try:
        async with asyncio.timeout(BROWSER_HEALTH_PROBE_SECONDS):
            return await machine_svc.browser_ready(machine_id)
    except Exception as e:
        logger.warning(f"Readiness probe of machine {machine_id} could not be judged: {e!r}")
        return None


async def _confirm_ready(
    machine_svc: MachineService,
    snapshot: MachineSnapshot,
    repair: Repair,
    now: datetime,
    is_leader: LeaderCheck | None,
) -> Repair | str:
    """For a ``starting`` row past its deadline about to be made ``hot``:
    readiness probes (``MachineService.browser_ready``), each bounded by
    ``phases.BROWSER_HEALTH_PROBE_SECONDS`` and gated on leadership.

    Ready → the repair stands (``hot``). Not ready → probed once more after
    ``READY_RECHECK_PAUSE_SECONDS``; not ready both times →
    ``destroy_queue`` (``start_not_ready``), ready the second time →
    ``hot``. A probe that cannot be judged (Fly did not answer the
    question) says nothing: ``_SKIPPED``, the row is left for the next pass,
    unless it has been ``starting`` past its deadline plus
    ``PROBE_UNAVAILABLE_EXTRA_SECONDS``, when it is decided on
    ``steel_health`` alone and the repair stands."""
    for attempt in (1, 2):
        if attempt == 2:
            await asyncio.sleep(READY_RECHECK_PAUSE_SECONDS)
        ready = await _probe_once(machine_svc, snapshot.id, is_leader)
        if ready is True:
            return repair
        if ready is None:
            if _probe_unavailable_too_long(snapshot, now):
                logger.warning(
                    f"Machine {snapshot.id}: the readiness probe is unavailable and "
                    f"the row has been starting over "
                    f"{deadline_for(snapshot.pool) + PROBE_UNAVAILABLE_EXTRA_SECONDS}s; "
                    f"deciding on steel_health alone (not critical): hot"
                )
                return repair
            return _SKIPPED
    return Repair(
        MOVE,
        "start_not_ready",
        to_state=states.DESTROY_QUEUE,
        event="machine_unhealthy",
        details=(
            "started past the start deadline, browser not taking a WebSocket "
            "on two probes"
        ),
    )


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


def _text(value: object, limit: int) -> str | None:
    """A non-empty string that fits its column, or None."""
    if isinstance(value, str) and value and len(value) <= limit:
        return value
    return None


def _orphan_row(fly: dict) -> dict:
    """Columns for an adopted orphan's row, from Fly's confirmed read, with
    the settings the replenisher would have used wherever Fly gives nothing
    usable. Never raises on an odd shape: an orphan that cannot be adopted
    would keep running, and billing, for ever."""
    config = fly.get("config")
    config = config if isinstance(config, dict) else {}
    guest = config.get("guest")
    guest = guest if isinstance(guest, dict) else {}
    cpu_kind, cpus = guest.get("cpu_kind"), guest.get("cpus")
    size = (
        f"{cpu_kind}-cpu-{cpus}x"
        if isinstance(cpu_kind, str) and cpu_kind and isinstance(cpus, int) and not isinstance(cpus, bool) and cpus > 0
        else None
    )
    return dict(
        machine_id=fly["id"],
        fly_app=settings.fly_browser_app,
        region=_text(fly.get("region"), 10) or settings.default_region,
        size=_text(size, 50) or settings.machine_size,
        image=_text(config.get("image"), 10_000) or "unknown",
        ip=_text(fly.get("private_ip"), 100),
    )


async def adopt_orphan(
    session_factory: SessionFactory,
    fly: dict,
    tombstone_generation: int | None = None,
) -> str | None:
    """Give an orphan a ``destroy_queue`` row, in one short transaction.

    Returns "adopted" (row inserted), "revived" (a ``destroyed`` tombstone
    requeued) or None (any other row exists: not an orphan, or not the
    tombstone the caller confirmed against). A tombstone is revived only if
    it still has ``tombstone_generation``; with None, none is. The ID is
    the primary key, so a registration racing with this conflicts instead
    of slipping through.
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

        if tombstone_generation is not None:
            result = await transition_machine(
                db,
                machine_id,
                states.DESTROY_QUEUE,
                {states.DESTROYED},
                expected_generation=tombstone_generation,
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


def orphan_candidate(fly: object, known_ids: set[str], now: datetime) -> bool:
    """Whether a Fly entry is an orphan worth adopting: a ``browser-*``
    machine with no row in the snapshot, not already going away, created at
    least ``ORPHAN_GRACE_SECONDS`` before ``now`` by a readable,
    timezone-aware ``created_at``."""
    if not isinstance(fly, dict):
        return False
    machine_id = fly.get("id")
    name = fly.get("name")
    if not isinstance(machine_id, str) or not machine_id or machine_id in known_ids:
        return False
    if len(machine_id) > Machine.id.type.length:
        return False  # cannot be one of ours: no row could hold it
    if not isinstance(name, str) or not name.startswith(ORPHAN_NAME_PREFIX):
        return False
    state = fly.get("state")
    # A state that is not a string says nothing; the read by ID that every
    # candidate gets before adoption requires a real one.
    if isinstance(state, str) and state in _FLY_GOING:
        return False
    created = _created_at(fly)
    if created is None:
        logger.warning(
            f"Fly machine {machine_id} ({name}) has no readable created_at; "
            f"not treating it as an orphan"
        )
        return False
    return (now - created).total_seconds() >= ORPHAN_GRACE_SECONDS


async def adopt_if_confirmed(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    listed: dict,
    known_ids: set[str],
    now: datetime,
    *,
    is_leader: LeaderCheck | None = None,
) -> str | None:
    """Adopt an orphan the list nominated, if a fresh read by ID confirms
    it: Fly must return a live machine that is still an orphan candidate. A
    404, a failed or unusable read, or a machine now going away means skip.
    Reads only; never asks Fly to change anything. ``is_leader`` is asked
    before the database pre-read, before the read by ID and before the
    adoption is written; ``NotLeader`` propagates, with nothing adopted."""
    machine_id = listed["id"]
    # A queued job that has not started does not start once leadership is
    # gone, not even its database read.
    require_leader(is_leader)
    # What the database holds before the read: a tombstone may be revived
    # only if it is still the one this read was made against, so a delete
    # that completes after the read is not undone.
    async with session_factory() as db:
        before = await read_machine_state(db, machine_id)
        await db.rollback()
    if before is not None and before[0] != states.DESTROYED:
        return None  # it has a live row now: not an orphan
    try:
        fresh = await confirm(machine_svc, machine_id, is_leader=is_leader)
    except NotLeader:
        raise
    except Exception as e:
        logger.warning(
            f"Could not read orphan {machine_id} from Fly ({e!r}); skipped this pass"
        )
        return None
    if fresh is None or not orphan_candidate(fresh, known_ids, now):
        logger.info(f"Orphan {machine_id} not confirmed by a fresh read; skipped")
        return None
    require_leader(is_leader)
    try:
        outcome = await adopt_orphan(
            session_factory,
            fresh,
            tombstone_generation=before[1] if before is not None else None,
        )
    except Exception as e:
        if not is_lock_timeout(e):
            raise
        logger.warning(
            f"Orphan {machine_id}: lock wait ran out (a registration may be "
            f"in progress); skipped this pass"
        )
        return None
    if outcome:
        logger.warning(
            f"Orphan machine {machine_id} ({fresh.get('name')}) {outcome}; "
            f"queued for destroy"
        )
    return outcome


# --- Live sessions without their machine ---


async def end_unbound_session(session_factory: SessionFactory, session_id: str) -> bool:
    """End one live session whose machine is not bound to it exactly, as
    ``lost`` with reason ``unbound``, in its own short transaction. The
    session row is locked and the binding checked again under the lock; a
    row another transaction holds is skipped for this pass. The machine is
    neither locked nor changed, and Fly is not called. Returns whether it
    ended the session.

    No grace period: a session and its binding are committed together (hot
    claim, cold-start phase 3) and ended together, and a binding is never
    added to an existing session, so a live session found unbound under its
    lock stays unbound.
    """
    async with session_factory() as db:
        await set_lock_timeout(db)
        # A row another transaction holds is skipped, not waited for: the
        # sweep runs first in the pass and must not hold up the repairs.
        # The next pass looks at it again.
        session = await lock_session(db, session_id, skip_locked=True)
        if session is None or session.status != "live" or await is_exactly_bound(db, session):
            await db.rollback()
            return False
        machine_id = session.machine_id
        await end_session(db, session_id, "lost", "unbound")
        await record_pool_event(
            db,
            event_type="session_lost",
            machine_id=machine_id,
            session_id=session_id,
            details="unbound",
        )
        await db.commit()
    logger.warning(
        f"Session {session_id} was live but machine {machine_id} is not bound "
        f"to it; ended as lost"
    )
    return True


async def sweep_unbound_sessions(
    session_factory: SessionFactory, *, is_leader: LeaderCheck | None = None
) -> list[str]:
    """End every live session whose machine is not bound to it exactly.
    Returns the IDs ended. A session whose row another transaction holds is
    skipped for this pass, without waiting. ``is_leader`` is asked before the
    candidates are read and before each session is ended; ``NotLeader``
    propagates, with the sessions not yet reached left as they are."""
    require_leader(is_leader)
    async with session_factory() as db:
        candidates = await unbound_live_session_ids(db)
        await db.rollback()
    ended = []
    for session_id in candidates:
        require_leader(is_leader)
        try:
            if await end_unbound_session(session_factory, session_id):
                ended.append(session_id)
        except Exception as e:
            if not is_lock_timeout(e):
                raise
            logger.warning(f"Session {session_id}: lock wait ran out; skipped this pass")
    return ended


# --- Assigned machines whose browser stops answering ---

# A hung Chromium (frozen, not crashed: Steel relaunches a crashed one in
# about 4 seconds) leaves Steel's /v1/health, and so ``steel_health``,
# passing. Only the readiness probe sees it: not ready, after the probe
# script's own timeout (exit 5), on every look. The looks here run the
# slower probe (``MachineService.assigned_browser_ready``: the script waits
# 10 seconds, the exec 12, and Fly's 408 is unknown), so a slow browser is
# not taken for a hung one. A stall can pass, so one look never ends a
# session:

# Not-ready answers in a row, for one machine under one assignment, that
# end the session...
NOT_READY_LOOKS = 3
# ...once the first and the latest of them are at least this far apart. One
# look per pass (15 seconds plus the pass's own time) puts the third look
# past it; three looks closer together wait for the next.
NOT_READY_SPAN_SECONDS = 30
# A streak whose latest not-ready answer is older than this is discarded, so
# blips minutes apart never add up. Above two passes whose looks all ran to
# their bound, so a machine whose look was skipped or unknown in between is
# still counted. (A ready answer clears a streak at once.)
NOT_READY_STALE_SECONDS = 120
# Looks run at most this many at once, each bounded by this (the slower
# probe's HTTP call: 15 seconds; a hung browser's look takes about 10)...
ASSIGNED_PROBE_CONCURRENCY = 5
ASSIGNED_LOOK_SECONDS = ASSIGNED_EXEC_HTTP_SECONDS
# ...and all of a pass's looks by this, two rounds of looks at their bound.
# Machines not reached are looked at first in the next pass
# (``NotReadyStreaks.order``). Every pass after this one starts later by
# the step's duration.
ASSIGNED_PROBE_STEP_SECONDS = 30
assert ASSIGNED_PROBE_STEP_SECONDS >= 2 * ASSIGNED_LOOK_SECONDS

# What a streak is counted under: machine ID, the generation of its
# assignment, its session ID. A new assignment of the machine is a new key.
StreakKey = tuple[str, int, str | None]


@dataclass
class _Streak:
    first: float  # when the first not-ready answer of the streak came
    last: float  # when the latest came
    count: int


def _key(snapshot: MachineSnapshot) -> StreakKey:
    return snapshot.id, snapshot.generation, snapshot.session_id


class NotReadyStreaks:
    """The not-ready answers of assigned machines' readiness looks, counted
    per assignment (``StreakKey``) across the dead watcher's passes. Kept in
    the memory of the leader's loop (``dead_watcher_loop``), which drops it
    whenever the process does not lead or has led with a break. ``clock`` is
    the monotonic clock the answers are timed on (``time.monotonic``)."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._streaks: dict[StreakKey, _Streak] = {}
        self._looked: dict[StreakKey, float] = {}  # when each was last looked at

    def reset(self) -> None:
        """No counts: the process does not lead, or leads again after a
        break."""
        self._streaks.clear()
        self._looked.clear()

    def keep(self, keys: set[StreakKey]) -> None:
        """Forget every assignment not in ``keys`` (the machine released,
        reassigned or moved on), and every stale streak."""
        now = self._clock()
        for key in [k for k in self._looked if k not in keys]:
            del self._looked[key]
        for key, streak in list(self._streaks.items()):
            if key not in keys or now - streak.last > NOT_READY_STALE_SECONDS:
                del self._streaks[key]

    def order(self, keys: list[StreakKey]) -> list[StreakKey]:
        """``keys``, the least recently looked at first (never first of
        all), so a pass cut off by its bound reaches the others next time."""
        return sorted(keys, key=lambda k: self._looked.get(k, float("-inf")))

    def looking(self, key: StreakKey) -> None:
        """A look at ``key`` begins (``order`` puts it last next time)."""
        self._looked[key] = self._clock()

    def record(self, key: StreakKey, ready: bool | None) -> float | None:
        """One look's answer: ready (True) clears the streak, not ready
        (False) adds to it, unknown (None) does neither. Returns how long
        the browser has not answered (seconds from the first not-ready
        answer of the streak to this one) once the streak has
        ``NOT_READY_LOOKS`` answers at least ``NOT_READY_SPAN_SECONDS``
        apart; otherwise None."""
        now = self._clock()
        if ready is None:
            return None
        if ready:
            self._streaks.pop(key, None)
            return None
        streak = self._streaks.get(key)
        if streak is None or now - streak.last > NOT_READY_STALE_SECONDS:
            streak = self._streaks[key] = _Streak(first=now, last=now, count=0)
        streak.count += 1
        streak.last = now
        if streak.count >= NOT_READY_LOOKS and now - streak.first >= NOT_READY_SPAN_SECONDS:
            return now - streak.first
        return None

    def count(self, key: StreakKey) -> int:
        streak = self._streaks.get(key)
        return streak.count if streak else 0


async def _assigned_look(
    machine_svc: MachineService, machine_id: str, is_leader: LeaderCheck | None
) -> bool | None:
    """One look at an assigned machine's browser
    (``MachineService.assigned_browser_ready``), bounded by
    ``ASSIGNED_LOOK_SECONDS`` and gated on leadership: True ready, False not
    ready, None unknown (``ReadinessUnknown``, Fly's 408 included; a
    transport error; out of time). ``NotLeader`` propagates."""
    require_leader(is_leader)
    try:
        async with asyncio.timeout(ASSIGNED_LOOK_SECONDS):
            return await machine_svc.assigned_browser_ready(machine_id)
    except Exception as e:
        logger.warning(
            f"Readiness look at assigned machine {machine_id} could not be judged: {e!r}"
        )
        return None


async def end_not_ready(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    snapshot: MachineSnapshot,
    looks: int,
    seconds: float,
    *,
    is_leader: LeaderCheck | None = None,
) -> bool:
    """End an assigned machine's session whose browser has answered not
    ready ``looks`` times over ``seconds``: the watcher's own repair
    (``apply_repair``), so one transaction, guarded on the snapshot's state
    (``assigned``) and generation, moves the machine to ``destroy_queue``
    (``assigned_not_ready``) and ends its session as ``lost``
    (``browser_not_ready``) only if that session is still live and bound to
    it. Destroyed, not stopped back to ``cold``: the browser is bad. Returns
    whether it applied; a machine that moved on since (released,
    reassigned, taken over) or a lock wait that ran out changes nothing.
    ``NotLeader`` propagates, with nothing written."""
    repair = Repair(
        MOVE,
        "assigned_not_ready",
        to_state=states.DESTROY_QUEUE,
        session_reason="browser_not_ready",
        event="machine_unhealthy",
        details=(
            f"assigned, browser not taking a WebSocket on {looks} looks "
            f"over {seconds:.0f}s"
        ),
    )
    if not await apply_repair(
        session_factory, machine_svc, snapshot, repair, is_leader=is_leader
    ):
        return False
    logger.warning(
        f"Machine {snapshot.id}: browser of session {snapshot.session_id} has not "
        f"answered for {seconds:.0f}s ({looks} not-ready looks); session ended "
        f"as lost, machine queued for destroy"
    )
    return True


async def probe_assigned(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    snapshots: list[MachineSnapshot],
    eligible: set[str],
    streaks: NotReadyStreaks,
    *,
    is_leader: LeaderCheck | None = None,
) -> list[str]:
    """One look of the readiness probe (``_assigned_look``) at the browser of
    each ``assigned`` row in ``snapshots`` whose ID is in ``eligible`` (the
    list reports it ``started`` and this pass's reconcile left it as it
    was); then, for each streak that has reached the threshold, the session
    is ended (``end_not_ready``). Returns the machine IDs whose session it
    ended.

    Streaks of assignments no longer in ``snapshots`` are dropped first.
    Looks run ``ASSIGNED_PROBE_CONCURRENCY`` at a time, the least recently
    looked at first, each bounded by ``ASSIGNED_LOOK_SECONDS``, all
    of them by ``ASSIGNED_PROBE_STEP_SECONDS``: a look cut off by that bound
    is unknown, and a machine not reached waits for the next pass. Unknown
    (``ReadinessUnknown``, Fly's 408 included; a transport error; a look out
    of time) neither counts nor clears: it fails open. ``is_leader`` is asked before each
    look and before each session is ended; ``NotLeader`` propagates once
    the looks in progress have returned, with nothing more sent or
    written."""
    assigned = {_key(s): s for s in snapshots if s.pool == states.ASSIGNED}
    streaks.keep(set(assigned))
    due = streaks.order([k for k, s in assigned.items() if s.id in eligible])
    if not due:
        return []

    semaphore = asyncio.Semaphore(ASSIGNED_PROBE_CONCURRENCY)
    reached: dict[StreakKey, float] = {}
    lost_lead = False

    async def look(key: StreakKey) -> None:
        nonlocal lost_lead
        async with semaphore:
            if lost_lead:
                return
            streaks.looking(key)
            try:
                ready = await _assigned_look(machine_svc, key[0], is_leader)
            except NotLeader:
                lost_lead = True
                return
            seconds = streaks.record(key, ready)
            if ready is False:
                logger.info(
                    f"Machine {key[0]} (session {key[2]}): browser not ready "
                    f"({streaks.count(key)} in a row)"
                )
            if seconds is not None:
                reached[key] = seconds

    try:
        async with asyncio.timeout(ASSIGNED_PROBE_STEP_SECONDS):
            await asyncio.gather(*(look(key) for key in due))
    except TimeoutError:
        logger.warning(
            f"Readiness looks at assigned machines ran past "
            f"{ASSIGNED_PROBE_STEP_SECONDS}s; the rest wait for the next pass"
        )
    if lost_lead:
        raise NotLeader()

    ended = []
    for key, seconds in reached.items():
        try:
            applied = await end_not_ready(
                session_factory,
                machine_svc,
                assigned[key],
                streaks.count(key),
                seconds,
                is_leader=is_leader,
            )
        except NotLeader:
            raise
        except Exception as e:
            logger.error(f"Ending the session on machine {key[0]} failed: {e!r}")
            continue
        if applied:
            ended.append(key[0])
    return ended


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
    machine_svc: MachineService,
    session_factory: SessionFactory | None = None,
    *,
    is_leader: LeaderCheck | None = None,
    streaks: NotReadyStreaks | None = None,
) -> None:
    """One reconciliation pass. No transaction is open during a Fly call, and
    nothing is changed on the strength of the list alone.

    With ``is_leader`` given (the loop passes it), ``NotLeader`` is raised
    instead of listing when it answers False, and every later Fly call of
    the pass is gated on it too.

    ``streaks`` (the loop passes its own, kept across passes) counts the
    assigned machines' not-ready answers; without one the pass starts with
    no counts, so its looks alone end no session."""
    session_factory = session_factory or async_session_factory
    streaks = streaks or NotReadyStreaks()

    try:
        await sweep_unbound_sessions(session_factory, is_leader=is_leader)
    except NotLeader:
        raise
    except Exception as e:
        # The sweep never holds up the machine repairs.
        logger.error(f"Sweep of unbound live sessions failed: {e!r}")

    require_leader(is_leader)
    snapshots, now = await take_snapshot(session_factory)

    require_leader(is_leader)
    try:
        fly_machines = await machine_svc.list_machines()
    except Exception as e:
        logger.error(f"Failed to list machines from Fly API: {e}")
        return
    entries = [
        m for m in fly_machines if isinstance(m, dict) and isinstance(m.get("id"), str)
    ]
    listed = {m["id"]: m for m in entries}
    known_ids = {s.id for s in snapshots}
    wall_now = datetime.now(timezone.utc)

    # The list only nominates. Every nomination is confirmed by a bounded
    # read by ID, a few at a time, and acted on in its own transaction.
    # One job per ID, however often Fly lists it. Filter first, then keep the
    # first eligible entry: a later duplicate that lacks a name or a creation
    # time must not hide an entry that qualifies.
    orphans: dict[str, dict] = {}
    for m in entries:
        if m["id"] not in orphans and orphan_candidate(m, known_ids, wall_now):
            orphans[m["id"]] = m
    jobs = [
        (
            machine_id,
            _bind(
                adopt_if_confirmed,
                session_factory,
                machine_svc,
                m,
                known_ids,
                wall_now,
                is_leader=is_leader,
            ),
        )
        for machine_id, m in orphans.items()
    ]
    # The rows reconcile looked at and left as they were.
    left: set[str] = set()

    async def reconcile_one(snapshot: MachineSnapshot) -> None:
        # reconcile returns at once, with no read, for rows the list does
        # not nominate.
        if not await reconcile(
            session_factory,
            machine_svc,
            snapshot,
            listed.get(snapshot.id),
            now,
            is_leader=is_leader,
        ):
            left.add(snapshot.id)

    jobs += [(snapshot.id, _bind(reconcile_one, snapshot)) for snapshot in snapshots]
    await run_bounded(jobs)

    # Last, so the looks never hold up a repair: an assigned machine Fly
    # lists started, and that no repair of this pass moved.
    if settings.assigned_probe_enabled:
        await probe_assigned(
            session_factory,
            machine_svc,
            snapshots,
            {
                s.id
                for s in snapshots
                if s.id in left and (listed.get(s.id) or {}).get("state") == "started"
            },
            streaks,
            is_leader=is_leader,
        )


def _bind(fn, *args, **kwargs):
    """A job for ``run_bounded``: ``fn(*args, **kwargs)`` when awaited."""
    return lambda: fn(*args, **kwargs)


async def dead_watcher_loop(
    machine_svc: MachineService,
    session_factory: SessionFactory | None = None,
    *,
    leadership: Leadership,
) -> None:
    """Background loop: one pass every ``INTERVAL_SECONDS``, run only when
    ``leadership.begin_cycle()`` (``LeaderLease``) gives a check at its top.
    The pass asks that check before every step and every Fly call; it fails
    from the first lapse in leadership on. A pass that returns is recorded in
    ``worker_cycles`` (``/ready``).

    ``session_factory`` defaults to the application's
    ``async_session_factory``, looked up at each pass. The not-ready counts
    of assigned machines (``NotReadyStreaks``) are the loop's, kept across
    its passes and dropped whenever the process does not lead, or leads
    again after a break in its leadership.
    """
    streaks = NotReadyStreaks()
    previous: LeaderCheck | None = None  # the last pass's check
    while True:
        is_leader = leadership.begin_cycle()
        if is_leader is None or (previous is not None and not previous()):
            # Counts made under an earlier lease say nothing now: another
            # instance may have led meanwhile. (The last pass's check is
            # bound to its epoch, so it fails after any break.)
            streaks.reset()
        previous = is_leader
        if is_leader is not None:
            try:
                await run_once(
                    machine_svc, session_factory, is_leader=is_leader, streaks=streaks
                )
                worker_cycles.completed(DEAD_WATCHER)
            except NotLeader:
                # The next cycle resets the counts: it does not lead, or this
                # pass's check, bound to its epoch, fails for good.
                logger.info("Dead watcher pass stopped: not the worker leader")
            except Exception as e:
                logger.error(f"Dead watcher error: {e}")

        await asyncio.sleep(INTERVAL_SECONDS)
