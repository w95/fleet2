"""The Fly phase shared by the workers' three-phase operations.

A claim is committed first (phase 1); the Fly call follows with no
transaction open (phase 2); the outcome is committed guarded on the claim
(phase 3). This module is phase 2.

What it guarantees, and what it cannot:

* Immediately before the Fly call it re-reads the row and calls Fly only if
  the row still has the state and generation the claim produced. A claim
  that someone else has taken over since (pool stop, the processor, another
  watcher past the deadline) sends nothing.
* The whole phase, re-check included, is bounded by ``FLY_PHASE_SECONDS``,
  well below the dead watcher's deadline, so a claim is never still acting
  when the deadline lets someone else take the row over.
* It cannot recall a request Fly has already accepted, and Fly has no
  fencing: a call sent just before a takeover still takes effect. The
  window is the gap between the re-check and Fly acting on the request.
"""

import asyncio
from collections.abc import Awaitable, Callable

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.operations import read_machine_state

SessionFactory = Callable[[], AsyncSession]

# Upper bound on a Fly phase, re-check included. Must stay well below the
# dead watcher's DEADLINE_SECONDS (90).
FLY_PHASE_SECONDS = 30


async def claim_holds(
    session_factory: SessionFactory, machine_id: str, state: str, generation: int
) -> bool:
    """Whether the committed row still has ``state`` and ``generation``. Read
    in its own short transaction, without locking."""
    async with session_factory() as db:
        found = await read_machine_state(db, machine_id)
        await db.rollback()
    return found == (state, generation)


async def fly_phase(
    session_factory: SessionFactory,
    machine_id: str,
    state: str,
    generation: int,
    call: Callable[[], Awaitable[object]],
) -> bool:
    """Re-check the claim, then make the Fly call, all within
    ``FLY_PHASE_SECONDS``.

    Returns False, without calling Fly, if the claim no longer holds; True
    once the call has returned. The call's own errors propagate, and running
    out of time raises ``TimeoutError``; either way the row is left as the
    claim left it.
    """
    async with asyncio.timeout(FLY_PHASE_SECONDS):
        if not await claim_holds(session_factory, machine_id, state, generation):
            return False
        await call()
        return True
