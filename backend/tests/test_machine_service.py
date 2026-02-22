"""Tests for MachineService (mocked HTTP)."""

import pytest
import pytest_asyncio

from httpx import AsyncClient, Response
from unittest.mock import AsyncMock, patch

from app.services.machine_service import MachineService


@pytest_asyncio.fixture
async def machine_svc():
    """Create MachineService with mocked HTTP client."""
    client = AsyncMock(spec=AsyncClient)
    svc = MachineService(http_client=client)
    svc._base_url = "https://api.machines.dev/v1"
    svc._app = "fleet-browsers"
    svc._token = "test-token"
    return svc


def _mock_response(status_code=200, json_data=None):
    resp = AsyncMock(spec=Response)
    resp.status_code = status_code
    resp.json.return_value = json_data or {}
    resp.raise_for_status = AsyncMock()
    return resp


@pytest.mark.asyncio
async def test_create_machine(machine_svc):
    machine_svc.client.post.return_value = _mock_response(
        200,
        {
            "id": "m_new",
            "private_ip": "fdaa::1",
            "state": "created",
        },
    )

    result = await machine_svc.create_machine(
        region="iad",
        image="test:latest",
        name="browser-abc",
    )

    assert result["id"] == "m_new"
    machine_svc.client.post.assert_called_once()


@pytest.mark.asyncio
async def test_start_machine(machine_svc):
    machine_svc.client.post.return_value = _mock_response(200)
    await machine_svc.start_machine("m_1")
    machine_svc.client.post.assert_called_once()


@pytest.mark.asyncio
async def test_stop_machine(machine_svc):
    machine_svc.client.post.return_value = _mock_response(200)
    await machine_svc.stop_machine("m_1")
    machine_svc.client.post.assert_called_once()


@pytest.mark.asyncio
async def test_destroy_machine(machine_svc):
    machine_svc.client.delete.return_value = _mock_response(200)
    await machine_svc.destroy_machine("m_1")
    machine_svc.client.delete.assert_called_once()


@pytest.mark.asyncio
async def test_get_machine(machine_svc):
    machine_svc.client.get.return_value = _mock_response(
        200, {"id": "m_1", "state": "started"}
    )
    result = await machine_svc.get_machine("m_1")
    assert result["id"] == "m_1"
    assert result["state"] == "started"


@pytest.mark.asyncio
async def test_list_machines(machine_svc):
    machine_svc.client.get.return_value = _mock_response(
        200, [{"id": "m_1"}, {"id": "m_2"}]
    )
    result = await machine_svc.list_machines()
    assert len(result) == 2


@pytest.mark.asyncio
async def test_wait_for_state_success(machine_svc):
    machine_svc.client.get.return_value = _mock_response(200)
    result = await machine_svc.wait_for_state("m_1", "started", timeout=30)
    assert result is True


@pytest.mark.asyncio
async def test_cordon(machine_svc):
    machine_svc.client.post.return_value = _mock_response(200)
    await machine_svc.cordon("m_1")
    machine_svc.client.post.assert_called_once()


@pytest.mark.asyncio
async def test_uncordon(machine_svc):
    machine_svc.client.post.return_value = _mock_response(200)
    await machine_svc.uncordon("m_1")
    machine_svc.client.post.assert_called_once()


@pytest.mark.asyncio
async def test_set_metadata(machine_svc):
    machine_svc.client.post.return_value = _mock_response(200)
    await machine_svc.set_metadata("m_1", "pool", "hot")
    machine_svc.client.post.assert_called_once()
