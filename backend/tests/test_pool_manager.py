"""Tests for the pool manager: creation, release and extension."""

from datetime import datetime, timedelta

import pytest
from sqlalchemy import select

from app.db import states
from app.db.models import Machine, PoolEvent, Session
from app.db.operations import create_machine_record, get_machine, get_session
from app.services.machine_flows import PoolPaused
from app.services.pool_manager import (
    ALREADY_ENDED,
    NOT_FOUND,
    RELEASED,
    NoMachines,
    PoolManager,
)


def _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory):
    return PoolManager(
        mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory=session_factory
    )


@pytest.mark.asyncio
async def test_create_session_hot_machine(
    db_session, session_factory, seed_machines, mock_machine_svc, mock_session_svc,
    mock_proxy_svc,
):
    """Creating a session claims a hot machine and links it to the session."""
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    result = await pm.create_session(ttl=600, api_key="test-key")

    assert result["status"] == "live"
    assert result["machine_id"] in ("m_hot1", "m_hot2")
    assert result["ttl"] == 600

    async with session_factory() as db:
        machine = await get_machine(db, result["machine_id"])
        assert (machine.pool, machine.session_id) == (states.ASSIGNED, result["id"])
        assert (await get_session(db, result["id"])).status == "live"
    # A hot machine needs no start.
    mock_machine_svc.start_machine.assert_not_called()


@pytest.mark.asyncio
async def test_create_session_registers_traffic_after_the_commit(
    db_session, session_factory, seed_machines, mock_machine_svc, mock_session_svc,
):
    """Uncordon then exactly one metadata write, the session's ID, and the
    session is already committed when the first call is. No ``pool`` key:
    Fly answers 429 to a second write sent straight after the first."""
    from app.services.proxy_service import ProxyService

    await db_session.commit()
    seen = []

    async def uncordon(machine_id):
        async with session_factory() as db:
            seen.append((await db.execute(select(Session.status))).scalars().all())

    mock_machine_svc.uncordon.side_effect = uncordon
    pm = PoolManager(
        mock_machine_svc, mock_session_svc, ProxyService(mock_machine_svc),
        session_factory=session_factory,
    )
    result = await pm.create_session(ttl=600)

    assert seen == [["live"]]
    mid = result["machine_id"]
    mock_machine_svc.uncordon.assert_called_once_with(mid)
    assert [c.args for c in mock_machine_svc.set_metadata.call_args_list] == [
        (mid, "session_id", result["id"]),
    ]


@pytest.mark.asyncio
async def test_create_session_cold_fallback(
    db_session, session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc
):
    """Falling back to a cold machine when no hot machine is available."""
    await create_machine_record(
        db_session, machine_id="m_only_cold", fly_app="fleet-browsers", region="iad",
        size="shared-cpu-2x", image="test:latest", ip="fdaa::10", pool="cold",
    )
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    result = await pm.create_session(ttl=300)

    assert result["status"] == "live"
    assert result["machine_id"] == "m_only_cold"
    mock_machine_svc.start_machine.assert_called_once_with("m_only_cold")
    mock_machine_svc.wait_for_state.assert_called_once()
    async with session_factory() as db:
        machine = await get_machine(db, "m_only_cold")
        assert (machine.pool, machine.session_id) == (states.ASSIGNED, result["id"])


@pytest.mark.asyncio
async def test_create_session_no_machines(
    session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc
):
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    with pytest.raises(NoMachines, match="No machines available"):
        await pm.create_session(ttl=600)
    # NoMachines is a RuntimeError, which the routes answer with 503.
    assert issubclass(NoMachines, RuntimeError)


@pytest.mark.asyncio
async def test_create_session_refused_while_paused(
    db_session, session_factory, seed_machines, mock_machine_svc, mock_session_svc,
    mock_proxy_svc,
):
    """A paused pool allocates nothing: the hot machine is untouched and no
    Fly call is made. The flag is read under the shared configuration lock."""
    from sqlalchemy import update

    from app.db.models import PoolConfig

    await db_session.execute(update(PoolConfig).values(paused=True))
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    with pytest.raises(PoolPaused):
        await pm.create_session(ttl=600)
    assert issubclass(PoolPaused, RuntimeError)

    async with session_factory() as db:
        assert (await get_machine(db, "m_hot1")).pool == states.HOT
        assert (await db.execute(select(Session.id))).first() is None
    mock_machine_svc.start_machine.assert_not_called()
    mock_machine_svc.uncordon.assert_not_called()


@pytest.mark.asyncio
async def test_release_session(
    db_session, session_factory, seed_machines, seed_sessions,
    mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    """Releasing a session ends it, stops its machine and, once Fly reports it
    stopped, marks it cold with the link cleared."""
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    result = await pm.release_session("sess_test1", reason="test")

    assert result.outcome == RELEASED
    async with session_factory() as db:
        session = await get_session(db, "sess_test1")
        assert session.status == "released"
        assert session.release_reason == "test"
        machine = await get_machine(db, "m_assigned")
        assert (machine.pool, machine.session_id) == (states.COLD, None)
        events = (await db.execute(select(PoolEvent.event_type))).scalars().all()
        assert events.count("session_released") == 1
    mock_machine_svc.cordon.assert_called_once_with("m_assigned")
    mock_machine_svc.stop_machine.assert_called_once_with("m_assigned")


@pytest.mark.asyncio
async def test_release_of_an_ended_session_does_nothing(
    db_session, session_factory, seed_machines, seed_sessions,
    mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    await pm.release_session("sess_test1", reason="first")
    mock_machine_svc.stop_machine.reset_mock()

    again = await pm.release_session("sess_test1", reason="second")

    assert (again.outcome, again.status) == (ALREADY_ENDED, "released")
    mock_machine_svc.stop_machine.assert_not_called()
    async with session_factory() as db:
        assert (await get_session(db, "sess_test1")).release_reason == "first"
        events = (await db.execute(select(PoolEvent.event_type))).scalars().all()
        assert events.count("session_released") == 1


@pytest.mark.asyncio
async def test_release_of_an_unknown_session(
    session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc
):
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    assert (await pm.release_session("nope")).outcome == NOT_FOUND


@pytest.mark.asyncio
async def test_extend_session(
    db_session, session_factory, seed_machines, seed_sessions,
    mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    result = await pm.extend_session("sess_test1", extend_by=300)

    assert result["ttl"] == 900  # 600 + 300
    assert "new_expires_at" in result
    async with session_factory() as db:
        assert (await get_session(db, "sess_test1")).ttl == 900


@pytest.mark.asyncio
async def test_extend_session_not_found(
    session_factory, mock_machine_svc, mock_session_svc, mock_proxy_svc
):
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)
    with pytest.raises(ValueError, match="not found or not live"):
        await pm.extend_session("nonexistent", extend_by=300)


@pytest.mark.asyncio
async def test_extend_refuses_a_session_past_its_expiry(
    db_session, session_factory, seed_machines, seed_sessions,
    mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    """Expiry is final at expires_at, whether or not the enforcer released it."""
    session = await get_session(db_session, "sess_test1")
    expired_at = datetime.utcnow() - timedelta(seconds=5)
    session.expires_at = expired_at
    await db_session.commit()
    pm = _pm(mock_machine_svc, mock_session_svc, mock_proxy_svc, session_factory)

    with pytest.raises(ValueError, match="expired"):
        await pm.extend_session("sess_test1", extend_by=300)

    async with session_factory() as db:
        found = await get_session(db, "sess_test1")
        assert (found.status, found.ttl) == ("live", 600)
