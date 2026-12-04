"""Authentication dependencies for FastAPI."""

import secrets

from fastapi import Depends, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.config import settings
from app.errors import ApiError

bearer_scheme = HTTPBearer(auto_error=False)


async def verify_api_key(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> str:
    """Verify API key from Bearer token. Returns the API key."""
    if not credentials:
        raise ApiError(
            status.HTTP_401_UNAUTHORIZED,
            "missing_credentials",
            "Missing authorization header",
        )

    token = credentials.credentials
    if token not in settings.api_key_list:
        raise ApiError(
            status.HTTP_403_FORBIDDEN,
            "invalid_api_key",
            "Invalid API key",
        )
    return token


async def verify_admin_token(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> str:
    """Verify admin token. Returns the token."""
    if not credentials:
        raise ApiError(
            status.HTTP_401_UNAUTHORIZED,
            "missing_credentials",
            "Missing authorization header",
        )

    token = credentials.credentials
    if token != settings.admin_token:
        raise ApiError(
            status.HTTP_403_FORBIDDEN,
            "invalid_admin_token",
            "Invalid admin token",
        )
    return token


def is_admin(credentials: HTTPAuthorizationCredentials | None) -> bool:
    """Whether ``credentials`` carry the admin token ``verify_admin_token``
    accepts, refusing nothing: for a route that answers everyone and tells
    the admin more (``/ready``). False while no admin token is configured.
    Compared in constant time."""
    expected = settings.admin_token
    if not expected or credentials is None:
        return False
    return secrets.compare_digest(credentials.credentials.encode(), expected.encode())


async def verify_internal_token(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> None:
    """Verify the shared secret used by the proxy on /internal/* routes.

    Fails closed: with no token configured, every request is refused.
    """
    expected = settings.internal_api_token
    if not expected:
        raise ApiError(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            "internal_token_not_configured",
            "Internal API token not configured",
        )

    if not credentials:
        raise ApiError(
            status.HTTP_401_UNAUTHORIZED,
            "missing_credentials",
            "Missing authorization header",
        )

    if not secrets.compare_digest(
        credentials.credentials.encode(), expected.encode()
    ):
        raise ApiError(
            status.HTTP_403_FORBIDDEN,
            "invalid_internal_token",
            "Invalid internal token",
        )
