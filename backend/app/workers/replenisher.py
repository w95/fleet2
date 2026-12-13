"""Replenisher: keeps the pool at its configured size, every 10 seconds.

One cycle reads the configuration and the machine counts in a short
read-only transaction, then works one machine at a time. Each machine, and
each step of it, has its own short transactions; no transaction is open
across a cycle or across a Fly call, and every transition result is checked.

Sizing:

* The total is every machine not ``destroyed`` and not ``destroying``. It
  includes ``provisioning``, so machines still being set up are not created
  twice, and ``stopping`` and ``destroy_queue``, as before.
* The warm count is ``hot`` plus ``starting``, read after the cycle's
  creations: a machine already being started is not started again. A cold
  start for a session in flight also counts, so it can delay a warm-up by
  one cycle; it never causes an extra one. The shortfall is warmed by up
  to ``WARM_CONCURRENCY`` warm-ups at once (``_warm_pool``), each with its
  own claim, so a slow or failing one does not hold up the others.

Creating a machine (``create_machine``):

1. Read the pause flag afresh, then Fly create. No row exists yet, so
   there is no claim to re-check.
2. Register the row in one transaction: the shared lock on the
   ``pool_config`` row, then ``insert_machine_if_absent`` as
   ``provisioning``, or ``destroy_queue`` if the pool is paused. If the row
   already exists the dead watcher has adopted the machine as an orphan:
   provision nothing and delete nothing.
3. Wait for Fly to report the new machine started (a read, and advisory:
   Fly starts a machine on create, and a stop sent mid-boot can be refused;
   the stop is sent whatever the wait says), then stop it
   with the kill timeout, confirm it stopped, and set its ``DOMAIN`` with
   ``skip_launch`` so the update does not start it. The stop and the update
   are each re-checked against the claim (``provisioning``, generation 0).
4. Read once more that Fly reports ``stopped``, then ``provisioning →
   cold``. ``cold`` means confirmed stopped.

Any failure in step 3 or 4 leaves the row ``provisioning``; the dead watcher
queues it for destroy past its deadline.

Warming a machine (``warm_up``): ``cold → starting`` under the shared lock,
committed; then ``machine_flows.start_claimed`` with ``hot`` as the target,
the helper session cold starts use too. The machine becomes ``hot`` only once
Fly reports it started and its browser is ready (a WebSocket upgrade
against Steel, probed inside the machine)
(``phases.wait_until_healthy``, up to ``phases.BROWSER_HEALTH_SECONDS``), so
a hot machine is one a session can use at once. A browser that is never
ready is a failed start: the machine stays ``starting``; the dead watcher,
past the ``starting`` deadline, queues it for destroy if Fly's
``steel_health`` is critical past the boot grace, else makes it ``hot``.

Leadership (``app.workers.leader``): the loop runs a cycle only while this
process leads, with a check bound to the epoch the cycle began in, so a cycle
that outlives a lapse stops even if leadership is regained: the pool it
counted may since have been filled by another process. Within a cycle,
``is_leader`` is asked before each machine is
created or claimed for warm-up, and immediately before every Fly call: the
create, the boot wait, the stop, each poll read, the ``DOMAIN`` update, the
start, the wait after it and each readiness probe. When it answers False the cycle stops with
``NotLeader`` and leaves rows as they are: a machine being set up stays
``provisioning``, one being warmed stays ``starting``, for the leader's dead
watcher past the deadline.

Backing off creation (``CreateBackoff``): a failed create ends creation
for that cycle and holds off the next create for
``CREATE_BACKOFF_BASE_SECONDS``, doubled after each further failure in a row
up to ``CREATE_BACKOFF_MAX_SECONDS``: 20, 40, 80, then 120 seconds. A wait
ends at the first cycle after it has passed, so the real gaps are rounded
up to the 10-second cycle. Two outcomes count as failures:

* the create raised: Fly refused it (say with 401, 422, 429 or a 5xx), or
  anything else it raises but ``NotLeader``. It is logged with Fly's status
  and the start of its body (``machine_service.fly_answer``);
* Fly accepted the create but its set-up did not complete (``INCOMPLETE``)
  for any reason but a pool stop: a Fly call failed, or, rarely, something
  else took the machine over (an admin destroying it mid set-up). The
  machine will be destroyed, not used, so creating another at once would
  only churn machines. The set-up's own error is logged where it happens.

A machine created and set up (``CREATED``), or adopted by the dead watcher
(``ADOPTED``), resets it; so does the process not leading, at the top of a
cycle or when a cycle stops with ``NotLeader``, so a process that regains
the lease starts with no wait. A paused pool leaves it as it is: a create
that returns ``PAUSED``, or a set-up cut short because the pool was stopped
meanwhile (``INCOMPLETE`` with the pause flag, read afresh, set). While it holds, the cycle creates nothing and says so once per wait,
with when it tries again; everything else in the cycle, the warm-ups
included, runs as usual. The state is the loop's, in memory.
"""

import asyncio
import logging
import math
import time
import uuid
from asyncio import FIRST_COMPLETED, create_task, gather, get_running_loop, wait
from collections.abc import Callable

from app.config import settings
from app.db import states
from app.db.engine import async_session_factory
from app.db.operations import (
    allocation_paused,
    claim_cold_machine,
    count_machines_by_pool,
    db_utc_now,
    get_pool_config,
    insert_machine_if_absent,
    record_pool_event,
    record_state_transition,
    set_lock_timeout,
    transition_machine,
)
from app.services.machine_flows import PoolPaused, start_claimed
from app.services.machine_service import MachineService, fly_answer
from app.workers.cycles import REPLENISHER, worker_cycles
from app.workers.phases import (
    STOP_POLL_SECONDS,
    BrowserUnhealthy,
    STOPPED,
    Claim,
    FlyCallFailed,
    LeaderCheck,
    Leadership,
    NotLeader,
    SessionFactory,
    bounded_fly,
    claim_window,
    claimed_call,
    poll_until_stopped,
    require_leader,
)

logger = logging.getLogger(__name__)

INTERVAL_SECONDS = 10

# After a failed create, no create is sent for this long; each further
# failure in a row doubles it, up to the maximum (``CreateBackoff``). The
# first wait is longer than ``INTERVAL_SECONDS``, or it would add nothing:
# a failure already ends creation for its cycle.
CREATE_BACKOFF_BASE_SECONDS = 20
CREATE_BACKOFF_MAX_SECONDS = 120

# Fly rate limit: at most one machine mutation flow started per second.
RATE_LIMIT_SECONDS = 1

# Warm-ups a cycle runs at once. Each waits for its machine's browser
# (up to ``phases.BROWSER_HEALTH_SECONDS``), so one at a time would refill a
# warm minimum of 5 in five sequential waits, and one browser that never
# passes would hold up the rest for its whole budget. Their starts are still
# sent ``RATE_LIMIT_SECONDS`` apart.
WARM_CONCURRENCY = 5

# How long creation waits for Fly to finish booting a new machine before it
# sends the stop anyway.
BOOT_WAIT_SECONDS = 20

# How long creation reads the machine after its DOMAIN update, waiting for
# Fly to report it stopped.
CONFIRM_STOPPED_SECONDS = 10

# Outcomes of ``create_machine`` and ``warm_up``.
CREATED = "created"  # provisioning → cold applied
WARMED = "warmed"  # starting → hot applied
PAUSED = "paused"  # the pool is paused; nothing more this cycle
ADOPTED = "adopted"  # the dead watcher adopted the machine first
NOTHING = "nothing"  # no cold machine to warm
INCOMPLETE = "incomplete"  # a step failed or the claim was taken over


class CreateBackoff:
    """When the replenisher may next send a Fly create. See the module
    docstring. ``clock`` is the monotonic clock the wait is kept on
    (``time.monotonic``)."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self.failures = 0  # failed creates in a row
        self._until = 0.0  # no create before clock() reaches this
        self._said = False  # the current wait has been logged

    def wait_left(self) -> float:
        """Seconds until a create may be sent; 0 when one may be now."""
        return max(0.0, self._until - self._clock())

    def failed(self) -> float:
        """A create failed: start the next, longer wait. Returns its length."""
        self.failures += 1
        delay = min(
            CREATE_BACKOFF_BASE_SECONDS * 2 ** (self.failures - 1),
            CREATE_BACKOFF_MAX_SECONDS,
        )
        self._until = self._clock() + delay
        self._said = False
        return delay

    def reset(self) -> None:
        """No wait: a machine was created and set up (or adopted), or the
        process is not leading."""
        self.failures = 0
        self._until = 0.0
        self._said = False

    def holds(self) -> bool:
        """Whether creation is to be skipped now. Logs it once per wait."""
        left = self.wait_left()
        if left <= 0:
            return False
        if not self._said:
            self._said = True
            logger.warning(
                f"Not creating machines: {self.failures} failed create(s) in a "
                f"row; next attempt in {math.ceil(left)}s"
            )
        return True


async def create_machine(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    region: str,
    image: str,
    *,
    is_leader: LeaderCheck | None = None,
) -> str:
    """Create, register and set up one machine. See the module docstring.

    The pause flag is read afresh immediately before the Fly create, so a
    pool stop committed earlier in the cycle stops it; a create already sent
    when pool stop commits is the accepted overlap, and registration then
    queues the machine for destroy.

    The Fly create raising propagates (the caller stops creating this
    cycle). A database error propagates too. ``NotLeader`` propagates when
    ``is_leader`` answers False before a Fly call: before the create nothing
    has happened; after it the row stays ``provisioning``.
    """
    if await _paused(session_factory):
        return PAUSED
    require_leader(is_leader)
    result = await machine_svc.create_machine(
        region=region, image=image, name=f"browser-{uuid.uuid4().hex[:8]}"
    )
    fly_id = result["id"]
    ip = result.get("private_ip") or result.get("privateIp") or ""

    async with session_factory() as db:
        await set_lock_timeout(db)
        paused = await allocation_paused(db)
        state = states.DESTROY_QUEUE if paused else states.PROVISIONING
        if not await insert_machine_if_absent(
            db,
            machine_id=fly_id,
            fly_app=settings.fly_browser_app,
            region=region,
            size=settings.machine_size,
            image=image,
            ip=ip,
            pool=state,
        ):
            await db.rollback()
            logger.warning(
                f"Machine {fly_id} already has a row (adopted as an orphan); "
                f"not provisioning it"
            )
            return ADOPTED
        await record_state_transition(
            db,
            fly_id,
            "created",
            state,
            "pool_paused" if paused else "replenisher",
            created_at=await db_utc_now(db),
        )
        await record_pool_event(
            db,
            event_type="machine_created",
            machine_id=fly_id,
            details=f"region={region}" + (" (pool paused: queued for destroy)" if paused else ""),
        )
        await db.commit()
    if paused:
        logger.warning(f"Pool paused while machine {fly_id} was created; queued for destroy")
        return PAUSED

    claim = Claim(fly_id, states.PROVISIONING, 0)
    try:
        done = await _set_up(session_factory, machine_svc, claim, result, is_leader)
    except NotLeader:
        logger.warning(
            f"Setting up machine {fly_id} stopped: not the worker leader; it "
            f"stays provisioning until the leader's dead watcher queues it "
            f"for destroy"
        )
        raise
    except FlyCallFailed as e:
        logger.error(
            f"Setting up machine {fly_id} failed: {e}; it stays provisioning "
            f"until the dead watcher queues it for destroy"
        )
        return INCOMPLETE
    if not done:
        return INCOMPLETE

    async with session_factory() as db:
        await set_lock_timeout(db)
        moved = await transition_machine(
            db,
            fly_id,
            states.COLD,
            {states.PROVISIONING},
            expected_generation=claim.generation,
            reason="provisioned",
        )
        if not moved.applied:
            await db.rollback()
            logger.warning(
                f"Machine {fly_id} was taken over while being set up "
                f"(now {moved.from_state}); not marked cold"
            )
            return INCOMPLETE
        await db.commit()
    logger.info(f"Created machine {fly_id} in {region}")
    return CREATED


async def _set_up(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    claim: Claim,
    created: dict,
    is_leader: LeaderCheck | None = None,
) -> bool:
    """Phase 2 of a creation. True once the machine is stopped, has its
    DOMAIN and Fly has reported it stopped after the last mutation. False
    when the claim was taken over or the stop was not confirmed. A failed
    Fly mutation raises ``FlyCallFailed``; ``is_leader`` answering False
    before any Fly call raises ``NotLeader`` (the boot wait's handler does
    not catch it, so no stop follows)."""
    fly_id = claim.machine_id
    loop = get_running_loop()

    # Advisory, deliberately: one of the two best-effort steps (the other is
    # a release's cordon). A read, whose outcome is not trusted: the stop is
    # sent either way, and a failure here leaves nothing to recover.
    end = await claim_window(
        session_factory, claim, BOOT_WAIT_SECONDS + 5, is_leader=is_leader
    )
    if end is None:
        return _taken_over(fly_id, "before the stop")
    wait = min(BOOT_WAIT_SECONDS, int(end - loop.time()) - 5)
    if wait >= 1:
        try:
            await bounded_fly(
                end,
                lambda: machine_svc.wait_for_state(fly_id, "started", timeout=wait),
                is_leader=is_leader,
            )
        except FlyCallFailed as e:
            logger.info(f"Machine {fly_id}: boot not confirmed ({e}); stopping it anyway")

    if not await claimed_call(
        session_factory,
        claim,
        lambda: machine_svc.stop_machine(fly_id),
        is_leader=is_leader,
    ):
        return _taken_over(fly_id, "before the stop")

    # Between two mutations: the poll ends with the claim's window, since
    # the update after it could not be sent any later.
    end = await claim_window(
        session_factory, claim, STOP_POLL_SECONDS, is_leader=is_leader
    )
    if end is None:
        return _taken_over(fly_id, "after the stop")
    seen = await poll_until_stopped(
        machine_svc, fly_id, end - loop.time(), is_leader=is_leader
    )
    if seen.outcome != STOPPED:
        logger.warning(
            f"Machine {fly_id}: stop not confirmed ({seen.outcome}, Fly last "
            f"said {seen.last_seen}); it stays provisioning"
        )
        return False

    if settings.use_browser_proxy:
        config = created.get("config") or {}
        env = config.get("env") or {}
        env["DOMAIN"] = f"{fly_id}.{settings.browser_proxy_domain}"
        config["env"] = env
        if not await claimed_call(
            session_factory,
            claim,
            lambda: machine_svc.update_machine(fly_id, config, skip_launch=True),
            is_leader=is_leader,
        ):
            return _taken_over(fly_id, "before the DOMAIN update")

    # cold means confirmed stopped after the last mutation: the update is
    # sent with skip_launch, and this read checks Fly kept it stopped.
    end = await claim_window(
        session_factory, claim, CONFIRM_STOPPED_SECONDS, is_leader=is_leader
    )
    if end is None:
        return _taken_over(fly_id, "before its stop was confirmed")
    seen = await poll_until_stopped(
        machine_svc, fly_id, end - loop.time(), is_leader=is_leader
    )
    if seen.outcome != STOPPED:
        logger.warning(
            f"Machine {fly_id} is not stopped after its set-up: Fly said "
            f"{seen.last_seen} ({seen.outcome}); it stays provisioning and "
            f"the dead watcher will queue it for destroy"
        )
        return False
    return True


def _taken_over(machine_id: str, when: str) -> bool:
    logger.warning(f"Machine {machine_id} was taken over {when}; nothing more sent")
    return False


async def warm_up(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    *,
    is_leader: LeaderCheck | None = None,
) -> str:
    """Claim one cold machine and make it hot once its browser is ready.
    A failed start, or a browser not ready in time
    (``phases.BrowserUnhealthy``), raises ``FlyCallFailed`` and leaves the
    machine ``starting``; a database error propagates. ``is_leader`` is
    asked before the claim, before the start and the wait, and before each
    readiness probe; answering False raises ``NotLeader``, with nothing
    claimed, or with the claimed machine left ``starting``."""
    claim = await _claim_warm(session_factory, is_leader)
    if isinstance(claim, str):
        return claim
    return await _warm_claimed(session_factory, machine_svc, claim, is_leader)


async def _claim_warm(
    session_factory: SessionFactory, is_leader: LeaderCheck | None
) -> Claim | str:
    """Phase 1 of a warm-up: ``cold → starting`` under the shared lock,
    committed. Returns the claim, or ``PAUSED`` / ``NOTHING``."""
    require_leader(is_leader)
    async with session_factory() as db:
        await set_lock_timeout(db)
        if await allocation_paused(db):
            await db.rollback()
            return PAUSED
        claimed = await claim_cold_machine(db, reason="replenisher_warm")
        if claimed is None:
            await db.rollback()
            return NOTHING
        claim = Claim(claimed.machine.id, states.STARTING, claimed.generation)
        await db.commit()
    return claim


async def _warm_claimed(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    claim: Claim,
    is_leader: LeaderCheck | None,
) -> str:
    """Phases 2 and 3 of a warm-up (``machine_flows.start_claimed`` to
    ``hot``). See ``warm_up``."""
    try:
        started = await start_claimed(
            session_factory,
            machine_svc,
            claim,
            states.HOT,
            reason="replenisher_warm",
            is_leader=is_leader,
        )
    except PoolPaused:
        return PAUSED
    except NotLeader:
        logger.warning(
            f"Warming machine {claim.machine_id} stopped: not the worker "
            f"leader; it stays starting until the leader's dead watcher "
            f"reconciles it"
        )
        raise
    if started is None or not started.result.applied:
        logger.warning(f"Machine {claim.machine_id} was taken over while warming")
        return INCOMPLETE
    logger.info(f"Started cold machine {claim.machine_id} -> hot")
    return WARMED


async def _paused(session_factory: SessionFactory) -> bool:
    """The committed pause flag, read in a short transaction of its own.
    Raises, so nothing is created, when the ``pool_config`` row is missing:
    registration would refuse the machine (the shared lock requires the
    row), leaving it an orphan on Fly."""
    async with session_factory() as db:
        config = await get_pool_config(db)
        paused = config.paused if config is not None else None
        await db.rollback()
    if paused is None:
        raise RuntimeError(
            "pool_config row 1 is missing; not creating machines "
            "(run the migrations: python -m app.db.migrate)"
        )
    return paused


async def _warm_counts(session_factory: SessionFactory) -> tuple[int, int]:
    """(hot + starting, cold), read now in a short transaction of its own."""
    async with session_factory() as db:
        counts = await count_machines_by_pool(db)
        await db.rollback()
    return (
        counts.get(states.HOT, 0) + counts.get(states.STARTING, 0),
        counts.get(states.COLD, 0),
    )


async def run_once(
    machine_svc: MachineService,
    session_factory: SessionFactory | None = None,
    *,
    is_leader: LeaderCheck | None = None,
    backoff: CreateBackoff | None = None,
) -> None:
    """One cycle: create machines up to the desired size, then warm cold
    machines up to the warm minimum, one at a time.

    ``is_leader`` (the loop passes it) is asked before every step that
    leads to a Fly call and before every Fly call; when it answers False
    the cycle stops at once and ``NotLeader`` propagates.

    ``backoff`` (the loop passes its own, kept across cycles) skips the
    creations while it holds and is told how each create ended; without
    one the cycle starts with no backoff."""
    session_factory = session_factory or async_session_factory
    backoff = backoff or CreateBackoff()

    # Plain values only: a rollback expires the ORM objects it loaded.
    async with session_factory() as db:
        config = await get_pool_config(db)
        counts = await count_machines_by_pool(db)
        if config and config.paused:
            await db.rollback()
            return
        desired_size = config.desired_pool_size if config else settings.desired_pool_size
        warm_min = config.warm_pool_min if config else settings.warm_pool_min
        max_burst = config.max_burst_size if config else settings.max_burst_size
        image = (
            config.browser_image if config and config.browser_image else settings.browser_image
        )
        region = config.default_region if config else settings.default_region
        await db.rollback()

    total = sum(n for pool, n in counts.items() if pool != states.DESTROYING)

    machines_needed = desired_size - total
    if machines_needed > 0 and backoff.holds():
        machines_needed = 0
    for _ in range(min(machines_needed, max_burst)):
        try:
            outcome = await create_machine(
                session_factory, machine_svc, region, image, is_leader=is_leader
            )
        except NotLeader:
            raise
        except Exception as e:
            # One failure ends creation for the cycle: the rest of the
            # shortfall would most likely be refused the same way.
            delay = backoff.failed()
            logger.error(
                f"Failed to create machine: {fly_answer(e) or repr(e)}; next "
                f"attempt in {delay}s ({backoff.failures} failed in a row)"
            )
            break
        if outcome == PAUSED:
            # Possibly before any create was sent: the backoff is left as it is.
            return
        if outcome == INCOMPLETE:
            if await _paused(session_factory):
                # Pool stop took the machine over mid set-up: an operator's
                # action, not a failure. As PAUSED: the backoff is left as it is.
                logger.info("Machine set-up cut short by a pool stop; creating no more")
                return
            # A set-up that failed is likely to fail again: create no more
            # this cycle, and back off, rather than churn machines that will
            # be destroyed. Its error was logged where it happened.
            delay = backoff.failed()
            logger.error(
                f"Machine set-up did not complete; next create attempt in "
                f"{delay}s ({backoff.failures} failed in a row)"
            )
            break
        backoff.reset()  # CREATED or ADOPTED
        await asyncio.sleep(RATE_LIMIT_SECONDS)

    await _warm_pool(session_factory, machine_svc, warm_min, max_burst, is_leader)


async def _warm_pool(
    session_factory: SessionFactory,
    machine_svc: MachineService,
    warm_min: int,
    max_burst: int,
    is_leader: LeaderCheck | None,
) -> None:
    """Warm cold machines up to the warm minimum: up to ``max_burst`` this
    cycle, at most ``WARM_CONCURRENCY`` at once.

    The counts are read again before each claim (sessions, other workers
    and the warm-ups already begun change them). Machines are claimed one
    after another, each claim its own short transaction, and each claimed
    machine's start is sent ``RATE_LIMIT_SECONDS`` after the last; the
    warm-ups then wait for Fly and for their browsers together. Each
    is its own flow (``_warm_claimed``): re-checked against its own claim
    before its start, and gated on leadership before every Fly call. One
    that fails (a failed start, a check that never passes) leaves its
    machine ``starting`` and does not stop the others already begun. A claim
    that finds the pool paused or no cold machine, a warm-up that ends so,
    ``NotLeader``, or a warm-up that failed before its health wait (a start
    Fly refused or that failed: Fly is likely in trouble, and every further
    claim would strand one more machine in ``starting``) ends the claiming;
    a warm-up whose start was sent but whose check never passed does not.
    ``NotLeader`` from any flow is raised once all have ended. If the cycle
    itself is cancelled (shutdown) or fails, the warm-ups still running are
    cancelled before it returns, so none outlives it."""
    running: set[asyncio.Task] = set()
    tasks: list[asyncio.Task] = []
    not_leader = False
    try:
        for i in range(max_burst):
            if len(running) >= WARM_CONCURRENCY:
                done, running = await wait(running, return_when=FIRST_COMPLETED)
            if i:
                await asyncio.sleep(RATE_LIMIT_SECONDS)
            if any(t.done() and _stops_warming(t) for t in tasks):
                break
            warm, cold = await _warm_counts(session_factory)
            if warm >= warm_min or cold == 0:
                break
            try:
                claim = await _claim_warm(session_factory, is_leader)
            except NotLeader:
                not_leader = True
                break
            if isinstance(claim, str):  # PAUSED or NOTHING
                break
            task = create_task(_warm_claimed(session_factory, machine_svc, claim, is_leader))
            tasks.append(task)
            running.add(task)
    except BaseException:
        # Cancelled (shutdown) or failed: the warm-ups must not outlive the
        # cycle, reading Fly and committing after the engine is disposed.
        for task in tasks:
            if not task.done():
                task.cancel()
        raise
    finally:
        outcomes = await gather(*tasks, return_exceptions=True)
    for outcome in outcomes:
        if isinstance(outcome, NotLeader):
            not_leader = True
        elif isinstance(outcome, FlyCallFailed):
            logger.error(
                f"Failed to start cold machine: {fly_answer(outcome) or outcome}; "
                f"it stays starting for the dead watcher"
            )
        elif isinstance(outcome, BaseException):
            logger.error(f"Failed to start cold machine: {outcome!r}")
    if not_leader:
        raise NotLeader()


def _stops_warming(task: asyncio.Task) -> bool:
    """Whether a finished warm-up says not to begin another this cycle: not
    the leader, the pool paused, no cold machine left, or a failure before
    its health wait (a start or its wait for ``started`` failed, or a
    database error). A check that never passed (``BrowserUnhealthy``) is
    that machine's trouble, not Fly's: the claiming goes on."""
    if task.cancelled():
        return True
    error = task.exception()
    if error is not None:
        return not isinstance(error, BrowserUnhealthy)
    return task.result() in (PAUSED, NOTHING)


async def replenisher_loop(
    machine_svc: MachineService,
    session_factory: SessionFactory | None = None,
    *,
    leadership: Leadership,
) -> None:
    """Background loop: one cycle every ``INTERVAL_SECONDS``, run only when
    ``leadership.begin_cycle()`` (``LeaderLease``) gives a check at its top.
    The cycle asks that check before every Fly call; it fails from the first
    lapse in leadership on, so a cycle never resumes after one.
    A cycle that returns is recorded in ``worker_cycles`` (``/ready``).

    ``session_factory`` defaults to the application's
    ``async_session_factory``, looked up at each cycle. The creation
    backoff (``CreateBackoff``) is the loop's, kept across its cycles.
    """
    backoff = CreateBackoff()
    while True:
        is_leader = leadership.begin_cycle()
        if is_leader is None:
            # Not leading: failures seen under an earlier lease say nothing
            # about when this process may lead again.
            backoff.reset()
        else:
            try:
                await run_once(
                    machine_svc, session_factory, is_leader=is_leader, backoff=backoff
                )
                worker_cycles.completed(REPLENISHER)
            except NotLeader:
                backoff.reset()
                logger.info("Replenisher cycle stopped: not the worker leader")
            except Exception as e:
                logger.error(f"Replenisher error: {e!r}")

        await asyncio.sleep(INTERVAL_SECONDS)

