"""The Machines API base URL: the production choice, and the test-only
FLY_API_BASE_URL override the end-to-end harness (e2e/) points at its fake
Fly."""

import httpx
import pytest

from app.config import Settings
from app.services import machine_service
from app.services.machine_service import MachineService

PUBLIC = "https://api.machines.dev/v1"
INTERNAL = "http://_api.internal:4280/v1"


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    """No FLY_API_BASE_URL or FLY_APP_NAME from the environment running the
    tests, and no .env file read."""
    monkeypatch.delenv("FLY_API_BASE_URL", raising=False)
    monkeypatch.delenv("FLY_APP_NAME", raising=False)
    monkeypatch.setitem(Settings.model_config, "env_file", None)


def test_unset_is_the_public_api():
    assert Settings().fly_api_base_url_override == ""
    assert Settings().fly_api_base_url == PUBLIC


def test_unset_on_fly_is_the_internal_api(monkeypatch):
    monkeypatch.setenv("FLY_APP_NAME", "fleet-control")
    assert Settings().fly_api_base_url == INTERNAL


def test_empty_is_the_same_as_unset(monkeypatch):
    monkeypatch.setenv("FLY_API_BASE_URL", "")
    assert Settings().fly_api_base_url == PUBLIC
    monkeypatch.setenv("FLY_APP_NAME", "fleet-control")
    assert Settings().fly_api_base_url == INTERNAL


@pytest.mark.parametrize("name", ["FLY_API_BASE_URL", "fly_api_base_url"])
def test_the_variable_overrides_the_public_api(monkeypatch, name):
    monkeypatch.setenv(name, "http://fakefly:4280/v1")
    assert Settings().fly_api_base_url == "http://fakefly:4280/v1"


def test_the_variable_overrides_the_internal_api(monkeypatch):
    monkeypatch.setenv("FLY_APP_NAME", "fleet-control")
    monkeypatch.setenv("FLY_API_BASE_URL", "http://fakefly:4280/v1")
    assert Settings().fly_api_base_url == "http://fakefly:4280/v1"


def test_a_trailing_slash_is_dropped(monkeypatch):
    monkeypatch.setenv("FLY_API_BASE_URL", "http://fakefly:4280/v1/")
    assert Settings().fly_api_base_url == "http://fakefly:4280/v1"


async def test_machine_service_calls_the_overridden_url(monkeypatch):
    monkeypatch.setenv("FLY_API_BASE_URL", "http://fakefly:4280/v1")
    monkeypatch.setattr(machine_service, "settings", Settings())
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        return httpx.Response(200, json=[])

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        await MachineService(http_client=client).list_machines()

    assert seen == ["http://fakefly:4280/v1/apps/fleet-browsers/machines"]
