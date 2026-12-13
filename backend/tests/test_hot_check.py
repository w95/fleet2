"""A session's hot claim checks its machine with Fly before handing it out
(F2): the database alone may call a machine hot that Fly reports stopped
(a browser that crashed stops its machine), destroyed or unreadable.

Unit tier (SQLite, Fly mocked). The same against real Postgres, with
concurrent allocations and the connection count during the read, is in
tests/pg/test_hot_check.py."""

import asyncio

import pytest
from sqlalchemy import select, update

from tests.worker_support import fly, last_power_call
from app.db import states
from app.db.models import Machine, MachineStateTransition, PoolConfig, PoolEvent, Session
from app.db.operations import create_machine_record, get_machine
from app.services import pool_manager
from app.services.machine_flows import PoolPaused
from app.services.pool_manager import NoMachines, PoolManager
from tests.test_create_bounds import drain


def _pm(machine_svc, session_svc, proxy_svc, session_factory):
    return PoolManager(machine_svc, session_svc, proxy_svc, session_factory=session_factory)


async def seed(db_session, *machines):
    for machine_id, pool in machines:
        await create_machine_record(
            db_session, machine_id=machine_id, fly_app="fleet-browsers", region="iad",
            size="shared-cpu-2x", image="test:latest", ip="fdaa::10", pool=pool,
        )
    await db_session.commit()


def fly_says(svc, answers: dict):
    """``find_machine`` answers ``answers[machine_id]``: a state, None for a
    404, an exception to raise, or ``"hang"``; ``started`` for any other
    machine. Records the machines read by a hot claim, in order: reads of a
    machine this mock has started (a cold start's wait for its health
    check) are not recorded."""
    read = []

    async def find(machine_id):
        if last_power_call(svc, machine_id) == "start_machine":
            # Started by a cold start: running, its browser healthy.
            return fly(machine_id, "started", started_ago=1)
        read.append(machine_id)
        answer = answers.get(machine_id, "started")
        if answer == "hang":
            await asyncio.Event().wait()
        if isinstance(answer, Exception):
            raise answer
        if answer is None:
            return None
        if answer == "started":
            # Running, its browser healthy as Fly's check says.
            return fly(machine_id, "started", started_ago=1)
        return {"id": machine_id, "state": answer}

    svc.find_machine.side_effect = find
    return read


async def transitions(session_factory, machine_id):
    async with session_factory() as db:
        rows = (
            await db.execute(
                select(MachineStateTransition)
                .where(MachineStateTransition.machine_id == machine_id)
                .order_by(MachineStateTransition.id)
            )
        ).scalars()
        return [(t.from_state, t.to_state, t.reason) for t in rows]


async def test_a_started_hot_machine_is_read_once_and_handed_out(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    await seed(db_session, ("h1", "hot"))
    read = fly_says(mock_machine_svc, {})
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    view = await pm.create_session(ttl=600)

    assert view["machine_id"] == "h1"
    assert read == ["h1"]  # exactly one read for the hot allocation
    mock_machine_svc.start_machine.assert_not_called()
    assert await transitions(session_factory, "h1") == [
        ("hot", "starting", "session_hot_check"),
        ("starting", "assigned", "session_claim"),
    ]
    async with session_factory() as db:
        machine = await get_machine(db, "h1")
        assert (machine.pool, machine.session_id) == (states.ASSIGNED, view["id"])
        # Running time kept counting through the check.
        assert machine.hot_since is not None


@pytest.mark.parametrize(
    "answer, left",
    [
        ("stopped", states.COLD),
        (None, states.DESTROYED),
        ("destroyed", states.DESTROYED),
        (RuntimeError("Fly answered 500"), states.STARTING),
        ("hang", states.STARTING),
        ("stopping", states.STARTING),
        ("suspended", states.STARTING),
    ],
    ids=["stopped", "404", "destroyed", "error", "timeout", "stopping", "suspended"],
)
async def test_a_hot_machine_fly_does_not_report_started_is_skipped(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
    monkeypatch, caplog, answer, left,
):
    await seed(db_session, ("h1", "hot"), ("c1", "cold"))
    monkeypatch.setattr(pool_manager, "HOT_CHECK_SECONDS", 0.1)
    read = fly_says(mock_machine_svc, {"h1": answer})
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    view = await pm.create_session(ttl=600)

    # Not handed out hot: the allocation went on to the cold path, which may
    # cold-start the machine it has just found stopped (now cold) as well as
    # the other one.
    assert read == ["h1"]
    assert "Hot machine h1 not handed out" in caplog.text
    if view["machine_id"] == "h1":
        assert answer == "stopped"
        mock_machine_svc.start_machine.assert_called_once_with("h1")
        assert [m[1] for m in await transitions(session_factory, "h1")] == [
            "starting", "cold", "starting", "assigned",
        ]
        return
    assert view["machine_id"] == "c1"
    mock_machine_svc.start_machine.assert_called_once_with("c1")
    async with session_factory() as db:
        machine = await get_machine(db, "h1")
        assert (machine.pool, machine.session_id) == (left, None)
        if left == states.DESTROYED:
            assert machine.destroyed_at is not None and machine.cost_cents is not None
        if left == states.COLD:
            assert machine.hot_since is None
        events = (await db.execute(select(PoolEvent.event_type))).scalars().all()
    expected_event = {
        states.COLD: "machine_state_reconciled", states.DESTROYED: "machine_lost",
    }.get(left)
    if expected_event:
        assert expected_event in events
    moves = await transitions(session_factory, "h1")
    assert moves[0] == ("hot", "starting", "session_hot_check")
    assert len(moves) == (1 if left == states.STARTING else 2)


async def test_the_next_hot_machine_is_tried(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    await seed(db_session, ("h1", "hot"), ("h2", "hot"))
    read = fly_says(mock_machine_svc, {"h1": "stopped"})
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    view = await pm.create_session(ttl=600)

    assert view["machine_id"] == "h2"
    assert sorted(read) == sorted(set(read))  # never the same machine twice
    assert read[-1] == "h2"
    mock_machine_svc.start_machine.assert_not_called()


async def test_hot_claims_stop_at_the_attempt_limit_then_the_cold_path(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    hot = [f"h{i}" for i in range(pool_manager.HOT_CLAIM_ATTEMPTS + 1)]
    await seed(db_session, *[(h, "hot") for h in hot])
    read = fly_says(mock_machine_svc, {h: "stopped" for h in hot})
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    view = await pm.create_session(ttl=600)

    assert len(read) == pool_manager.HOT_CLAIM_ATTEMPTS == len(set(read))
    # One machine was never claimed; the session came from a cold start of
    # a machine found stopped (now cold).
    async with session_factory() as db:
        pools = dict((await db.execute(select(Machine.id, Machine.pool))).all())
    [untouched] = [h for h in hot if h not in read]
    assert pools[untouched] == states.HOT
    assert view["machine_id"] in read
    mock_machine_svc.start_machine.assert_called_once_with(view["machine_id"])


@pytest.mark.parametrize(
    "answer", [RuntimeError("Fly answered 500"), "hang", "stopping"],
    ids=["error", "timeout", "other-state"],
)
async def test_an_answer_that_is_not_definite_ends_the_hot_path(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
    monkeypatch, answer,
):
    """A failed or timed out read (or a state that leaves the machine to the
    dead watcher) claims no more hot machines: the cold path follows at
    once, and the other hot machine is not stranded too."""
    await seed(db_session, ("h1", "hot"), ("h2", "hot"), ("c1", "cold"))
    monkeypatch.setattr(pool_manager, "HOT_CHECK_SECONDS", 0.1)
    read = fly_says(mock_machine_svc, {"h1": answer, "h2": answer})
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    view = await pm.create_session(ttl=600)

    assert len(read) == 1
    stranded = read[0]
    other = "h2" if stranded == "h1" else "h1"
    assert view["machine_id"] == "c1"
    async with session_factory() as db:
        pools = dict((await db.execute(select(Machine.id, Machine.pool))).all())
    assert (pools[stranded], pools[other]) == (states.STARTING, states.HOT)


async def test_no_machine_when_the_hot_read_fails_and_nothing_is_cold(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    await seed(db_session, ("h1", "hot"))
    fly_says(mock_machine_svc, {"h1": RuntimeError("down")})
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    with pytest.raises(NoMachines):
        await pm.create_session(ttl=600)

    async with session_factory() as db:
        pools = dict((await db.execute(select(Machine.id, Machine.pool))).all())
        assert (await db.execute(select(Session.id))).first() is None
    # Left in flight for the dead watcher, as after a failed start.
    assert pools == {"h1": states.STARTING}


async def test_no_further_hot_machine_without_room_for_a_cold_start_after_it(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
    monkeypatch,
):
    """The deadline in small: a first hot attempt slow enough that another
    one would not leave a full cold start's time goes straight on to the
    cold path, and the cold start runs whole."""
    for name, value in (
        ("HOT_ATTEMPT_SECONDS", 0.3), ("COLD_ATTEMPT_SECONDS", 0.5),
        ("REGISTRATION_SECONDS", 0.1), ("CREATE_DEADLINE_SECONDS", 0.9),
    ):
        monkeypatch.setattr(pool_manager, name, value)
    await seed(db_session, ("h1", "hot"), ("h2", "hot"))
    read = []

    async def slow_stopped(machine_id):
        if last_power_call(mock_machine_svc, machine_id) == "start_machine":
            # The cold start's wait for its health check: passing at once.
            return fly(machine_id, "started", started_ago=1)
        read.append(machine_id)
        await asyncio.sleep(0.15)
        return {"id": machine_id, "state": "stopped"}

    mock_machine_svc.find_machine.side_effect = slow_stopped
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    view = await pm.create_session(ttl=600)

    assert len(read) == 1  # the definite "stopped" alone would allow another
    [first] = read
    assert view["machine_id"] == first  # cold-started once it was cold
    mock_machine_svc.start_machine.assert_called_once_with(first)
    async with session_factory() as db:
        other = "h2" if first == "h1" else "h1"
        assert (await get_machine(db, other)).pool == states.HOT


async def test_no_further_cold_start_without_room_for_it(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
    monkeypatch,
):
    for name, value in (
        ("COLD_ATTEMPT_SECONDS", 0.5), ("REGISTRATION_SECONDS", 0.1),
        ("CREATE_DEADLINE_SECONDS", 1.0),
    ):
        monkeypatch.setattr(pool_manager, name, value)
    await seed(db_session, ("c1", "cold"), ("c2", "cold"))

    async def slow_failure(machine_id):
        await asyncio.sleep(0.6)
        raise RuntimeError("Fly answered 500")

    mock_machine_svc.start_machine.side_effect = slow_failure
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    # Answered before the deadline, without beginning a start it could not
    # finish.
    with pytest.raises(NoMachines, match="cold exhausted"):
        await pm.create_session(ttl=600)
    assert mock_machine_svc.start_machine.await_count == 1


async def test_a_pool_paused_during_the_check_allocates_nothing(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    await seed(db_session, ("h1", "hot"))

    async def pause_then_answer(machine_id):
        async with session_factory() as db:
            await db.execute(update(PoolConfig).values(paused=True))
            await db.commit()
        return {"id": machine_id, "state": "started"}

    mock_machine_svc.find_machine.side_effect = pause_then_answer
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    with pytest.raises(PoolPaused):
        await pm.create_session(ttl=600)

    async with session_factory() as db:
        assert (await db.execute(select(Session.id))).first() is None
    mock_machine_svc.uncordon.assert_not_called()


async def test_a_client_gone_before_the_commit_returns_the_checked_machine_to_hot(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    await seed(db_session, ("h1", "hot"))
    read = fly_says(mock_machine_svc, {})
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    async def gone():
        return True

    with pytest.raises(pool_manager.ClientGone):
        await pm.create_session(ttl=600, is_disconnected=gone)
    await drain()

    assert read == ["h1"]
    assert await transitions(session_factory, "h1") == [
        ("hot", "starting", "session_hot_check"),
        ("starting", "hot", "client_gone"),
    ]
    mock_machine_svc.stop_machine.assert_not_called()


async def test_a_cold_start_that_hangs_to_its_bound_still_leaves_room_for_another(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc,
    monkeypatch,
):
    """The deadline in small: a first cold start that fails only at its
    start request's bound leaves a full cold start's budget for the next
    machine, though not that plus registration's (0.55s left: at least the
    0.5s budget, below 0.6s), and the next machine is tried and handed
    out."""
    for name, value in (
        ("HOT_ATTEMPT_SECONDS", 0.3), ("COLD_ATTEMPT_SECONDS", 0.5),
        ("REGISTRATION_SECONDS", 0.1), ("CREATE_DEADLINE_SECONDS", 1.2),
    ):
        monkeypatch.setattr(pool_manager, name, value)
    await seed(db_session, ("c1", "cold"), ("c2", "cold"))
    starts = []

    async def first_hangs(machine_id):
        starts.append(machine_id)
        if len(starts) == 1:
            await asyncio.sleep(0.65)
            raise TimeoutError("start request bound")

    mock_machine_svc.start_machine.side_effect = first_hangs
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    view = await pm.create_session(ttl=600)

    assert len(starts) == 2 and view["machine_id"] == starts[1]
