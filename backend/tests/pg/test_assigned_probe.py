"""The dead watcher ending a session whose browser stopped answering, on
real Postgres: one transaction moves the machine to destroy_queue
(assigned_not_ready) and ends its session as lost (browser_not_ready),
guarded on the generation the not-ready answers were counted under."""

from datetime import datetime, timedelta
from unittest.mock import AsyncMock

from sqlalchemy import select

from app.db import operations as ops
from app.db import states
from app.db.models import Machine, MachineStateTransition, PoolEvent, Session
from app.workers.dead_watcher import NotReadyStreaks, end_not_ready, run_once, take_snapshot
from tests.leader_support import FakeClock
from tests.pg.helpers import make_machine
from tests.worker_support import fly, fly_service


async def _seed_assigned(pg_seed, generation=4):
    now = datetime.utcnow()
    await pg_seed(
        make_machine("m1", pool="assigned", session_id="s1", generation=generation, hot_since=now),
        Session(
            id="s1",
            machine_id="m1",
            status="live",
            ttl=600,
            started_at=now,
            expires_at=now + timedelta(seconds=600),
        ),
    )


async def _state(pg_sessions):
    async with pg_sessions() as db:
        m = await db.get(Machine, "m1")
        s = await db.get(Session, "s1")
        moves = [
            (t.from_state, t.to_state, t.reason)
            for t in await db.scalars(
                select(MachineStateTransition).where(MachineStateTransition.machine_id == "m1")
            )
        ]
        found = [(e.event_type, e.session_id, e.details) for e in await db.scalars(select(PoolEvent))]
        return m, s, moves, found


async def test_three_not_ready_passes_end_the_session_in_one_transaction(pg_seed, pg_sessions):
    await _seed_assigned(pg_seed)
    svc = fly_service([fly("m1", "started")])
    svc.assigned_browser_ready = AsyncMock(return_value=False)
    clock = FakeClock()
    streaks = NotReadyStreaks(clock)

    for i in range(3):
        if i:
            clock.advance(18)
        await run_once(svc, pg_sessions, streaks=streaks)

    m, s, moves, found = await _state(pg_sessions)
    assert (m.pool, m.session_id, m.generation) == (states.DESTROY_QUEUE, None, 5)
    assert m.hot_since is not None  # still running until destroyed: still billed
    assert (s.status, s.release_reason) == ("lost", "browser_not_ready")
    assert s.released_at is not None
    assert moves == [("assigned", "destroy_queue", "assigned_not_ready")]
    assert ("session_lost", "s1", "browser_not_ready") in found
    assert any(e[0] == "machine_unhealthy" and "3 looks over 36s" in e[2] for e in found)


async def test_the_action_is_guarded_on_the_generation(pg_seed, pg_sessions):
    """The not-ready answers were counted under generation 4; the machine
    has since been released and assigned to another session (generation 6):
    nothing changes."""
    await _seed_assigned(pg_seed)
    snapshot = await _snapshot(pg_sessions)
    async with pg_sessions() as db:
        await ops.set_lock_timeout(db)
        await ops.update_session_status(db, "s1", "released", "user_release")
        result = await ops.transition_machine(
            db, "m1", states.STOPPING, {states.ASSIGNED}, session_id=None
        )
        assert result.applied
        result = await ops.transition_machine(
            db, "m1", states.ASSIGNED, {states.STOPPING}, session_id="s2"
        )
        assert result.applied
        now = datetime.utcnow()
        db.add(Session(id="s2", machine_id="m1", status="live", ttl=600, started_at=now,
                       expires_at=now + timedelta(seconds=600)))
        await db.commit()

    applied = await end_not_ready(pg_sessions, fly_service(), snapshot, 3, 36)

    assert applied is False
    async with pg_sessions() as db:
        m = await db.get(Machine, "m1")
        s1 = await db.get(Session, "s1")
        s2 = await db.get(Session, "s2")
    assert (m.pool, m.session_id, m.generation) == (states.ASSIGNED, "s2", 6)
    assert (s1.status, s1.release_reason) == ("released", "user_release")
    assert s2.status == "live"


async def test_a_session_no_longer_live_is_left_as_it_is(pg_seed, pg_sessions):
    """The session ended on its own (say its TTL) while the machine's row
    still reads assigned with the counted generation: the machine is queued
    for destroy, the session keeps its own end."""
    await _seed_assigned(pg_seed)
    snapshot = await _snapshot(pg_sessions)
    async with pg_sessions() as db:
        await ops.update_session_status(db, "s1", "released", "ttl_expired")
        await db.commit()

    assert await end_not_ready(pg_sessions, fly_service(), snapshot, 3, 36)

    m, s, moves, found = await _state(pg_sessions)
    assert m.pool == states.DESTROY_QUEUE
    assert (s.status, s.release_reason) == ("released", "ttl_expired")
    assert [e for e in found if e[0] == "session_lost"] == []


async def _snapshot(pg_sessions):
    snapshots, _ = await take_snapshot(pg_sessions)
    (snapshot,) = [s for s in snapshots if s.id == "m1"]
    assert (snapshot.pool, snapshot.generation, snapshot.session_id) == ("assigned", 4, "s1")
    return snapshot
