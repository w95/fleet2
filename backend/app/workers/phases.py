"""Timing and Fly-call rules shared by the workers.

The workers' three-phase operations commit a claim first (phase 1), make the
Fly call with no transaction open (phase 2), and commit the outcome guarded on
the claim (phase 3). ``fly_phase`` is phase 2. The dead watcher also reads
machines from Fly to confirm what the list says; ``confirm`` and
``run_bounded`` bound those reads.

What ``fly_phase`` guarantees, and what it cannot:

* Immediately before the Fly call it re-reads the row and calls Fly only if
  the row still has the state and generation the claim produced, and the
  claim is younger than ``DEADLINE_SECONDS``. Past that age the dead watcher
  may take the row over, so an aged claim sends nothing even if nobody has
  yet.
* The phase, re-check included, ends by ``FLY_PHASE_SECONDS`` after it
  starts and, for the call, by ``DEADLINE_MARGIN_SECONDS`` before the
  claim's deadline, whichever comes first. The claim's time left is counted
  from the start of the re-check, so a slow re-check shortens the call's
  budget instead of extending it. A claim is never still acting
  when the deadline lets someone else take the row over.
* It cannot recall a request Fly has already accepted, and Fly has no
  fencing: a call sent just before a takeover still takes effect. The
  window is the gap between the re-check and Fly acting on the request.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Iterable

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.operations import read_claim
from app.services.machine_service import MachineService

logger = logging.getLogger(__name__)

SessionFactory = Callable[[], AsyncSession]

# How long a row may stay in an in-flight state before the dead watcher takes
# it over: a 30s start request and a 35s wait, plus margin.
DEADLINE_SECONDS = 90

# Upper bound on a Fly phase, re-check included.
FLY_PHASE_SECONDS = 30

# A Fly call must be over this long before its claim's deadline.
DEADLINE_MARGIN_SECONDS = 5

# Upper bound on one confirmation read, whatever the HTTP client allows.
CONFIRM_READ_SECONDS = 10

# Confirmation reads (and the repairs that follow them) run at most this many
# at a time, so one slow machine does not hold up the others.
CONFIRM_CONCURRENCY = 4

assert FLY_PHASE_SECONDS + DEADLINE_MARGIN_SECONDS < DEADLINE_SECONDS


async def claim_time_left(
    session_factory: SessionFactory, machine_id: str, state: str, generation: int
) -> float | None:
    """Seconds until the claim reaches ``DEADLINE_SECONDS``, by the database
    clock, or None if the committed row no longer has ``state`` and
    ``generation`` or the claim is at or past its deadline. Read in its own
    short transaction, without locking."""
    async with session_factory() as db:
        found = await read_claim(db, machine_id)
        await db.rollback()
    if found is None:
        return None
    pool, found_generation, changed_at, now = found
    if (pool, found_generation) != (state, generation) or changed_at is None:
        return None
    left = DEADLINE_SECONDS - (now - changed_at).total_seconds()
    return left if left > 0 else None


async def fly_phase(
    session_factory: SessionFactory,
    machine_id: str,
    state: str,
    generation: int,
    call: Callable[[], Awaitable[object]],
) -> bool:
    """Re-check the claim, then make the Fly call within the bounds above.

    Returns False, without calling Fly, if the claim no longer holds or has
    too little time left; True once the call has returned. The call's own
    errors propagate, and running out of time raises ``TimeoutError``;
    either way the row is left as the claim left it.
    """
    loop = asyncio.get_running_loop()
    # Taken before the re-check: the time the re-check itself takes counts
    # against the claim, never in its favour.
    started = loop.time()
    phase_end = started + FLY_PHASE_SECONDS
    async with asyncio.timeout_at(phase_end):
        left = await claim_time_left(session_factory, machine_id, state, generation)
    if left is None:
        return False
    end = min(phase_end, started + left - DEADLINE_MARGIN_SECONDS)
    if end <= loop.time():
        return False
    async with asyncio.timeout_at(end):
        await call()
    return True


async def confirm(machine_svc: MachineService, machine_id: str) -> dict | None:
    """Read one machine from Fly, within ``CONFIRM_READ_SECONDS``. None means
    Fly answered 404. A failure, an unusable answer or running out of time
    raises; the caller then knows nothing about the machine."""
    async with asyncio.timeout(CONFIRM_READ_SECONDS):
        return await machine_svc.find_machine(machine_id)


async def run_bounded(
    jobs: Iterable[tuple[str, Callable[[], Awaitable[object]]]],
    limit: int | None = None,
) -> None:
    """Run ``(machine_id, job)`` pairs at most ``limit`` at a time
    (``CONFIRM_CONCURRENCY`` by default, read at call time). A job that
    raises is logged and does not affect the others."""
    semaphore = asyncio.Semaphore(limit or CONFIRM_CONCURRENCY)

    async def one(machine_id: str, job: Callable[[], Awaitable[object]]) -> None:
        async with semaphore:
            try:
                await job()
            except Exception as e:
                logger.error(f"Dead watcher failed on machine {machine_id}: {e!r}")

    await asyncio.gather(*(one(machine_id, job) for machine_id, job in jobs))
