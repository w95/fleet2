"""Tests for the pool manager."""

import pytest
import pytest_asyncio
from unittest.mock import AsyncMock

from app.db.operations import create_machine_record, get_session
from app.services.pool_manager import PoolManager


@pytest.mark.asyncio
async def test_create_session_hot_machine(
    db_session, seed_machines, mock_machine_svc, mock_session_svc, mock_proxy_svc
):
    """Test creating a session claims a hot machine."""
    pm = PoolManager(mock_machine_svc, mock_session_svc, mock_proxy_svc)
    result = await pm.create_session(db_session, ttl=600, api_key="test-key")

    assert result["status"] == "live"
    assert result["machine_id"] in ("m_hot1", "m_hot2")
    assert "id" in result
    assert result["ttl"] == 600

    # Verify steel session was created
    mock_session_svc.create_steel_session.assert_called_once()
    # Verify proxy was registered
    mock_proxy_svc.register_session.assert_called_once()


@pytest.mark.asyncio
async def test_create_session_cold_fallback(
    db_session, mock_machine_svc, mock_session_svc, mock_proxy_svc
):
    """Test falling back to a cold machine when no hot machines available."""
    # Create only a cold machine
    await create_machine_record(
        db_session,
        machine_id="m_only_cold",
        fly_app="fleet-browsers",
        region="iad",
        size="shared-cpu-2x",
        image="test:latest",
        ip="fdaa::10",
        pool="cold",
    )

    pm = PoolManager(mock_machine_svc, mock_session_svc, mock_proxy_svc)
    result = await pm.create_session(db_session, ttl=300)

    assert result["status"] == "live"
    assert result["machine_id"] == "m_only_cold"

    # Verify machine was started
    mock_machine_svc.start_machine.assert_called_once_with("m_only_cold")
    mock_machine_svc.wait_for_state.assert_called_once()


@pytest.mark.asyncio
async def test_create_session_no_machines(
    db_session, mock_machine_svc, mock_session_svc, mock_proxy_svc
):
    """Test error when no machines available."""
    pm = PoolManager(mock_machine_svc, mock_session_svc, mock_proxy_svc)

    with pytest.raises(RuntimeError, match="No machines available"):
        await pm.create_session(db_session, ttl=600)


@pytest.mark.asyncio
async def test_release_session(
    db_session, seed_machines, seed_sessions,
    mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    """Test releasing a session stops the machine."""
    pm = PoolManager(mock_machine_svc, mock_session_svc, mock_proxy_svc)
    await pm.release_session(db_session, "sess_test1", reason="test")

    session = await get_session(db_session, "sess_test1")
    assert session.status == "released"
    assert session.release_reason == "test"

    # Machine should be stopped
    mock_machine_svc.stop_machine.assert_called_once_with("m_assigned")
    mock_proxy_svc.unregister_session.assert_called_once_with("m_assigned")


@pytest.mark.asyncio
async def test_extend_session(
    db_session, seed_machines, seed_sessions,
    mock_machine_svc, mock_session_svc, mock_proxy_svc,
):
    """Test extending a session TTL."""
    pm = PoolManager(mock_machine_svc, mock_session_svc, mock_proxy_svc)
    result = await pm.extend_session(db_session, "sess_test1", extend_by=300)

    assert result["ttl"] == 900  # 600 + 300
    assert "new_expires_at" in result


@pytest.mark.asyncio
async def test_extend_session_not_found(
    db_session, mock_machine_svc, mock_session_svc, mock_proxy_svc
):
    """Test extending a non-existent session."""
    pm = PoolManager(mock_machine_svc, mock_session_svc, mock_proxy_svc)
    with pytest.raises(ValueError, match="not found or not live"):
        await pm.extend_session(db_session, "nonexistent", extend_by=300)
