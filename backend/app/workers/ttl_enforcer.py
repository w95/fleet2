"""TTL enforcer: releases expired sessions every 5 seconds.

One cycle:

1. Read the IDs of live sessions past ``expires_at`` (database clock), in a
   short read-only transaction.
2. Phase 1 of the release for each, in its own transaction
   (``PoolManager.begin_release`` with ``expired_only``): the session row is
   locked and its expiry checked again under the lock, so an extend that
   committed after the scan keeps the session alive.
3. Phases 2 and 3 (cordon, stop, poll, ``cold``) for the machines claimed,
   at most ``STOP_CONCURRENCY`` at a time, with no transaction open.

No transaction spans two sessions: one shared transaction around the loop
would hold several session and machine pairs at once and could deadlock with
pool stop, which locks every live session in ID order. Expiry itself does not
wait for this worker: the resolve endpoint refuses a session past
``expires_at`` and extend refuses it too.

Leadership (``app.workers.leader``): the loop runs a cycle only while this
process leads, with a check bound to the epoch the cycle began in, and no new
release is begun once ``is_leader`` answers False.
The stops are ``PoolManager.finish_release`` with ``is_leader`` passed, so
each cordon, stop and poll read is sent only while this process leads; a
request's release (``release_session``) passes nothing and is never gated.
A stop cut off this way leaves its machine ``stopping`` for the leader's dead
watcher.

Each stop sends at most ``STOP_ATTEMPTS`` stops (a request's release retries
until its 45-second limit). The stops run ``STOP_CONCURRENCY`` at a time and
each claim may be sent under only until 85 seconds after its phase 1, so a
stop that held its slot for the whole limit would keep the later ones from
sending anything at all. Two attempts keep a slot's worst case where it was
before retries (a 15-second request or a 15-second poll, twice), give a
transient failure a second chance, and leave the rest to the dead watcher.
The session's open connections do not wait for the stop: the proxy's
re-check closes them once resolve reports the session expired.
"""

import asyncio
import logging

from app.db.engine import async_session_factory
from app.db.operations import expired_session_ids
from app.services.machine_service import MachineService
from app.services.pool_manager import RELEASED, PoolManager
from app.services.proxy_service import ProxyService
from app.services.session_service import SessionService
from app.workers.cycles import TTL_ENFORCER, worker_cycles
from app.workers.phases import Claim, LeaderCheck, Leadership, NotLeader, SessionFactory

logger = logging.getLogger(__name__)

INTERVAL_SECONDS = 5

# Machines of expired sessions stopped at the same time.
STOP_CONCURRENCY = 5

# Stops sent per machine by one cycle (see the module docstring).
STOP_ATTEMPTS = 2

REASON = "ttl_expired"


async def run_once(
    pool_mgr: PoolManager,
    session_factory: SessionFactory,
    *,
    is_leader: LeaderCheck | None = None,
) -> list[str]:
    """One cycle. Returns the IDs of the sessions this cycle ended.

    With ``is_leader`` given (the loop passes it), no release is begun once
    it answers False, and every Fly call of the stops is gated on it."""
    async with session_factory() as db:
        expired = await expired_session_ids(db)
        await db.rollback()

    ended: list[str] = []
    claims: list[Claim] = []
    for session_id in expired:
        if is_leader is not None and not is_leader():
            logger.info(
                "TTL enforcer stopped beginning releases: not the worker leader"
            )
            break
        try:
            start = await pool_mgr.begin_release(session_id, REASON, expired_only=True)
        except Exception as e:
            logger.error(f"Failed to release expired session {session_id}: {e!r}")
            continue
        if start.outcome != RELEASED:
            logger.info(f"Session {session_id} not released by the TTL enforcer ({start.outcome})")
            continue
        logger.info(f"TTL expired for session {session_id}")
        ended.append(session_id)
        if start.claim is not None:
            claims.append(start.claim)

    semaphore = asyncio.Semaphore(STOP_CONCURRENCY)

    async def stop(claim: Claim) -> None:
        async with semaphore:
            try:
                await pool_mgr.finish_release(
                    claim, REASON, is_leader=is_leader, max_attempts=STOP_ATTEMPTS
                )
            except Exception as e:
                logger.error(f"Failed to stop machine {claim.machine_id} of an expired session: {e!r}")

    await asyncio.gather(*(stop(claim) for claim in claims))
    return ended


async def ttl_enforcer_loop(
    machine_svc: MachineService,
    session_svc: SessionService,
    proxy_svc: ProxyService,
    session_factory: SessionFactory | None = None,
    *,
    leadership: Leadership,
) -> None:
    """Background loop: one cycle every ``INTERVAL_SECONDS``, run only when
    ``leadership.begin_cycle()`` (``LeaderLease``) gives a check at its top.
    The cycle asks that check before every release and every Fly call; it
    fails from the first lapse in leadership on.
    A cycle that returns is recorded in ``worker_cycles`` (``/ready``).

    ``session_factory`` defaults to the application's
    ``async_session_factory``, looked up at each cycle.
    """
    while True:
        is_leader = leadership.begin_cycle()
        if is_leader is not None:
            factory = session_factory or async_session_factory
            pool_mgr = PoolManager(machine_svc, session_svc, proxy_svc, factory)
            try:
                await run_once(pool_mgr, factory, is_leader=is_leader)
                worker_cycles.completed(TTL_ENFORCER)
            except NotLeader:
                logger.info("TTL enforcer cycle stopped: not the worker leader")
            except Exception as e:
                logger.error(f"TTL enforcer error: {e!r}")

        await asyncio.sleep(INTERVAL_SECONDS)
