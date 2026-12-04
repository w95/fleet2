"""A path ID with a control character answers 404, as an unknown ID does.

Postgres cannot store a NUL byte in text, so before this check such a
request reached asyncpg and came back as a 500 (found by the e2e suite)."""

import pytest
from httpx import ASGITransport, AsyncClient

from app.config import settings
from app.main import HSTS_HEADER, app

ADMIN = "admin-token-for-path-tests"
KEY = "key-for-path-tests"
INTERNAL = "internal-token-for-path-tests"


@pytest.fixture
def tokens(monkeypatch):
    monkeypatch.setattr(settings, "admin_token", ADMIN)
    monkeypatch.setattr(settings, "api_keys", KEY)
    monkeypatch.setattr(settings, "internal_api_token", INTERNAL)


CASES = [
    ("GET", "/sessions/abc%00def", KEY),
    ("DELETE", "/sessions/abc%00def", KEY),
    ("PATCH", "/sessions/abc%01def/extend", KEY),
    ("GET", "/internal/resolve/abc%00def", INTERNAL),
    ("GET", "/api/ui/machines/abc%00def", ADMIN),
    ("POST", "/api/ui/machines/abc%7Fdef/stop", ADMIN),
    ("DELETE", "/api/ui/sessions/abc%0Adef", ADMIN),
]


@pytest.mark.parametrize("method,path,token", CASES)
async def test_a_control_character_in_a_path_id_is_not_found(tokens, method, path, token):
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        kwargs = {"json": {"extend_by": 60}} if method == "PATCH" else {}
        response = await client.request(
            method, path, headers={"Authorization": f"Bearer {token}"}, **kwargs
        )
    assert response.status_code == 404, response.text
    body = response.json()
    assert body["code"] == "not_found"
    assert body["request_id"] == response.headers["x-request-id"]
    assert response.headers["strict-transport-security"] == HSTS_HEADER


async def test_the_check_runs_before_the_database(tokens, monkeypatch):
    """The database is never asked about such an ID: the dependency raises
    before the route, so a database that would fail is never reached."""
    from app.db import engine as db_engine

    def boom(*args, **kwargs):
        raise AssertionError("the database was used")

    monkeypatch.setattr(db_engine, "async_session_factory", boom)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(
            "/sessions/abc%00def", headers={"Authorization": f"Bearer {KEY}"}
        )
    assert response.status_code == 404
