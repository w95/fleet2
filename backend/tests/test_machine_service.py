"""Tests for MachineService (mocked HTTP)."""

import pytest
import pytest_asyncio

from httpx import AsyncClient, HTTPStatusError, MockTransport, Request, Response
from unittest.mock import AsyncMock, patch

from app.services.machine_service import FlyResponseError, MachineService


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


def _real_response(status_code: int, method: str) -> Response:
    """A real httpx response, so raise_for_status behaves as in production."""
    return Response(status_code, request=Request(method, "https://fly.test/m_1"))


@pytest.mark.parametrize("status_code", [200, 404])
async def test_destroy_succeeds_when_the_machine_is_gone(machine_svc, status_code):
    machine_svc.client.delete.return_value = _real_response(status_code, "DELETE")

    await machine_svc.destroy_machine("m_1")

    machine_svc.client.delete.assert_awaited_once()
    assert machine_svc.client.delete.await_args.args[0].endswith("/machines/m_1")


@pytest.mark.parametrize("status_code", [401, 409, 500])
async def test_destroy_raises_on_other_errors(machine_svc, status_code):
    machine_svc.client.delete.return_value = _real_response(status_code, "DELETE")

    with pytest.raises(HTTPStatusError):
        await machine_svc.destroy_machine("m_1")


@pytest.mark.parametrize(
    "kwargs, timeout", [({}, "10s"), ({"kill_timeout": 25}, "25s")]
)
async def test_stop_sends_a_kill_timeout(machine_svc, kwargs, timeout):
    machine_svc.client.post.return_value = _real_response(200, "POST")

    await machine_svc.stop_machine("m_1", **kwargs)

    machine_svc.client.post.assert_awaited_once()
    assert machine_svc.client.post.await_args.args[0].endswith("/machines/m_1/stop")
    assert machine_svc.client.post.await_args.kwargs["json"] == {"timeout": timeout}


async def test_stop_raises_on_an_error_status(machine_svc):
    machine_svc.client.post.return_value = _real_response(500, "POST")

    with pytest.raises(HTTPStatusError):
        await machine_svc.stop_machine("m_1")


@pytest.mark.parametrize(
    "status_code, body, expected",
    [(200, {"id": "m_1", "state": "started"}, {"id": "m_1", "state": "started"}), (404, {"error": "x"}, None)],
    ids=["found", "gone"],
)
async def test_find_machine(machine_svc, status_code, body, expected):
    machine_svc.client.get.return_value = Response(
        status_code, json=body, request=Request("GET", "https://fly.test/m_1")
    )

    assert await machine_svc.find_machine("m_1") == expected

    assert machine_svc.client.get.await_args.args[0].endswith("/machines/m_1")


@pytest.mark.parametrize("status_code", [401, 500, 503])
async def test_find_machine_raises_on_other_errors(machine_svc, status_code):
    machine_svc.client.get.return_value = _real_response(status_code, "GET")

    with pytest.raises(HTTPStatusError):
        await machine_svc.find_machine("m_1")


def _service(handler) -> MachineService:
    """The real service and a real httpx client over a mocked transport."""
    return MachineService(http_client=AsyncClient(transport=MockTransport(handler)))


def _answering(status_code: int, content: bytes) -> MachineService:
    return _service(lambda request: Response(status_code, content=content))


GOOD = b'{"id": "m_1", "state": "started"}'
# Successful answers that say nothing about the machine asked for.
UNUSABLE = {
    "null": b"null",
    "list": b"[]",
    "machine-in-a-list": b"[" + GOOD + b"]",
    "string": b'"x"',
    "number": b"0",
    "empty-object": b"{}",
    "not-json": b"<html>bad gateway</html>",
    "empty-body": b"",
    "wrong-id": b'{"id": "m_2", "state": "started"}',
    "no-id": b'{"state": "started"}',
    "no-state": b'{"id": "m_1"}',
    "empty-state": b'{"id": "m_1", "state": ""}',
    "null-state": b'{"id": "m_1", "state": null}',
    "state-not-a-string": b'{"id": "m_1", "state": 3}',
}


@pytest.mark.parametrize("content", UNUSABLE.values(), ids=UNUSABLE.keys())
@pytest.mark.parametrize("status_code", [200, 204])
async def test_find_machine_refuses_an_unusable_success(status_code, content):
    if status_code == 204:
        content = b""

    with pytest.raises(FlyResponseError):
        await _answering(status_code, content).find_machine("m_1")


async def test_find_machine_reads_none_only_from_a_404():
    assert await _answering(404, b"").find_machine("m_1") is None
    assert await _answering(200, GOOD).find_machine("m_1") == {
        "id": "m_1",
        "state": "started",
    }
    with pytest.raises(HTTPStatusError):
        await _answering(500, GOOD).find_machine("m_1")


@pytest.mark.parametrize(
    "content",
    [b"null", b"{}", b'{"machines": []}', b'"x"', b"0", b"nope", b""],
    ids=["null", "object", "wrapped", "string", "number", "not-json", "empty"],
)
async def test_list_machines_refuses_what_is_not_a_list(content):
    with pytest.raises(FlyResponseError):
        await _answering(200, content).list_machines()


async def test_list_machines_returns_the_array():
    assert await _answering(200, b"[]").list_machines() == []
    assert await _answering(200, b"[" + GOOD + b"]").list_machines() == [
        {"id": "m_1", "state": "started"}
    ]
    with pytest.raises(HTTPStatusError):
        await _answering(500, b"[]").list_machines()


@pytest.mark.asyncio
async def test_create_machine_configures_both_health_checks(machine_svc):
    """steel_health (Steel's API, HTTP on 3000) and chrome_cdp (a Steel
    route that needs the browser, HTTP on 3000): starts wait for both."""
    machine_svc.client.post.return_value = _mock_response(200, {"id": "m_new"})

    await machine_svc.create_machine(region="iad", image="test:latest", name="browser-abc")

    checks = machine_svc.client.post.call_args.kwargs["json"]["config"]["checks"]
    assert checks == {
        "steel_health": {
            "type": "http", "port": 3000, "method": "GET", "path": "/v1/health",
            "interval": "10s", "timeout": "5s", "grace_period": "30s",
        },
        # A Steel route that answers 200 only once the browser is up. Not a
        # TCP check of port 9222: Chromium binds it to loopback, where Fly's
        # checker cannot reach it (tried on real Fly; it never passed).
        "chrome_cdp": {
            "type": "http", "port": 3000, "method": "GET",
            "path": "/v1/sessions/current/live-details",
            "interval": "10s", "timeout": "5s", "grace_period": "30s",
        },
    }
