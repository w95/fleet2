"""The admin token is checked by one constant-time comparison
(``app.auth.dependencies.is_admin``): ``verify_admin_token`` refuses on it,
and ``/ready`` asks it to decide whether to add details. Refusals keep their
status, code and body.
"""

import pytest
import pytest_asyncio
from fastapi.security import HTTPAuthorizationCredentials
from httpx import ASGITransport, AsyncClient

from app.auth import dependencies
from app.auth.dependencies import is_admin, verify_admin_token
from app.config import settings
from app.db.engine import get_db
from app.errors import ApiError
from app.main import app

ADMIN_TOKEN = "admin-token-for-auth-tests"


@pytest.fixture(autouse=True)
def admin_token(monkeypatch):
    monkeypatch.setattr(settings, "admin_token", ADMIN_TOKEN)


def bearer(token: str) -> HTTPAuthorizationCredentials:
    return HTTPAuthorizationCredentials(scheme="Bearer", credentials=token)


@pytest.fixture
def comparisons(monkeypatch):
    """Every constant-time comparison the auth module makes."""
    made = []
    real = dependencies.secrets.compare_digest

    def counted(a, b):
        made.append((a, b))
        return real(a, b)

    monkeypatch.setattr(dependencies.secrets, "compare_digest", counted)
    return made


async def test_the_admin_token_is_accepted(comparisons):
    assert await verify_admin_token(bearer(ADMIN_TOKEN)) == ADMIN_TOKEN
    assert comparisons == [(ADMIN_TOKEN.encode(), ADMIN_TOKEN.encode())]


@pytest.mark.parametrize(
    "token",
    ["wrong", ADMIN_TOKEN + "x", ADMIN_TOKEN[:-1], ADMIN_TOKEN.upper()],
    ids=["wrong", "longer", "prefix", "case"],
)
async def test_a_wrong_token_is_refused_with_the_same_code(comparisons, token):
    with pytest.raises(ApiError) as refused:
        await verify_admin_token(bearer(token))

    assert refused.value.status_code == 403
    assert refused.value.code == "invalid_admin_token"
    assert refused.value.detail == "Invalid admin token"
    # Decided by the constant-time comparison, not by ``!=``.
    assert comparisons == [(token.encode(), ADMIN_TOKEN.encode())]


async def test_missing_credentials_are_refused_as_before(comparisons):
    with pytest.raises(ApiError) as refused:
        await verify_admin_token(None)

    assert refused.value.status_code == 401
    assert refused.value.code == "missing_credentials"
    assert comparisons == []


async def test_with_no_admin_token_configured_every_token_is_refused(monkeypatch):
    monkeypatch.setattr(settings, "admin_token", "")

    with pytest.raises(ApiError) as refused:
        await verify_admin_token(bearer("anything"))

    assert refused.value.status_code == 403
    assert refused.value.code == "invalid_admin_token"


async def test_verify_admin_token_decides_with_is_admin(monkeypatch):
    asked = []

    def spy(credentials):
        asked.append(credentials.credentials)
        return False

    monkeypatch.setattr(dependencies, "is_admin", spy)

    with pytest.raises(ApiError):
        await verify_admin_token(bearer(ADMIN_TOKEN))

    assert asked == [ADMIN_TOKEN]


def test_is_admin_and_verify_admin_token_agree():
    for token in (ADMIN_TOKEN, "wrong", ""):
        assert is_admin(bearer(token)) is (token == ADMIN_TOKEN)


@pytest_asyncio.fixture
async def client():
    async def no_database():
        raise AssertionError("a refused request must not reach the database")
        yield  # pragma: no cover

    app.dependency_overrides[get_db] = no_database
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            yield c
    finally:
        app.dependency_overrides.pop(get_db, None)


async def test_an_admin_route_refuses_a_wrong_token_in_the_error_format(client):
    resp = await client.get(
        "/api/ui/dashboard",
        headers={"Authorization": "Bearer wrong", "X-Request-ID": "auth-req-1"},
    )

    assert resp.status_code == 403
    assert resp.json() == {
        "detail": "Invalid admin token",
        "code": "invalid_admin_token",
        "request_id": "auth-req-1",
    }
