"""Application configuration via pydantic-settings."""

import os

from pydantic import ValidationError, field_validator
from pydantic_settings import BaseSettings

# The one line a process prints when it cannot start for want of a database
# URL. It names the variable and the form of its value, never a value.
DATABASE_URL_MISSING = (
    "DATABASE_URL is not set or is empty: set it, in the environment or in a .env file in the "
    "working directory, to the database's URL "
    "(postgresql+asyncpg://USER:PASSWORD@HOST:PORT/DATABASE)"
)


class Settings(BaseSettings):
    # Fly.io
    fly_api_token: str = ""
    fly_browser_app: str = "fleet-browsers"
    fly_org: str = ""
    browser_image: str = "registry.fly.io/fleet/steel-browser:latest"

    # Database. Required, with no default: a default once sent a test run to
    # an unrelated database that happened to listen on localhost:5432. The
    # server, the migration runner and Alembic all refuse to start without
    # it rather than guess (see load_settings).
    database_url: str

    # Pool
    warm_pool_min: int = 5
    desired_pool_size: int = 20
    max_burst_size: int = 5
    machine_size: str = "shared-cpu-2x"
    machine_memory_mb: int = 2048
    default_region: str = "iad"

    # Sessions
    default_session_ttl: int = 600
    max_session_ttl: int = 3600
    steel_port: int = 3000

    # Auth
    api_keys: str = ""
    admin_token: str = ""
    # Shared secret between the control plane and the Go proxy. Guards the
    # /internal/* API and the proxy's direct machine-ID route. The internal
    # API refuses every request while this is empty.
    internal_api_token: str = ""

    # Browser proxy (routes through Fly proxy app for local dev)
    browser_proxy_domain: str = ""  # e.g., "vibesite.app"

    # App
    api_port: int = 8080

    # Cost
    hourly_rate: float = 0.0092

    model_config = {"env_prefix": "", "case_sensitive": False, "env_file": ".env", "env_file_encoding": "utf-8"}

    @field_validator("database_url")
    @classmethod
    def _database_url_not_blank(cls, value: str) -> str:
        # `DATABASE_URL=`, as an unfilled .env leaves it, is as missing as
        # no variable at all.
        if not value.strip():
            raise ValueError("DATABASE_URL is empty")
        return value

    @property
    def running_on_fly(self) -> bool:
        """Whether this process is deployed on Fly (Fly sets FLY_APP_NAME)."""
        return bool(os.environ.get("FLY_APP_NAME"))

    @property
    def fly_api_base_url(self) -> str:
        """Use internal API when running on Fly, external otherwise."""
        if self.running_on_fly:
            return "http://_api.internal:4280/v1"
        return "https://api.machines.dev/v1"

    @property
    def use_browser_proxy(self) -> bool:
        """Whether to route browser requests through the proxy app."""
        return bool(self.browser_proxy_domain)

    @property
    def session_routing_configured(self) -> bool:
        """Whether sessions can be given their own, session-scoped URL.

        Per-session URLs only exist through the proxy domain. Without it
        every session shares the browser app's public URL, which is neither
        authenticated nor pinned to a machine. That is tolerated for local
        development only, never for a deployment on Fly.
        """
        return self.use_browser_proxy or not self.running_on_fly

    @property
    def api_key_list(self) -> list[str]:
        """Parse comma-separated API keys."""
        if not self.api_keys:
            return []
        return [k.strip() for k in self.api_keys.split(",") if k.strip()]


def load_settings() -> Settings:
    """The settings, from the environment and ``.env``.

    A missing or empty DATABASE_URL raises ``SystemExit`` carrying the single
    line ``DATABASE_URL_MISSING``: Python prints it to stderr and exits 1,
    with no traceback, so a process that cannot reach its database stops at
    startup saying why. Any other invalid setting raises pydantic's
    ``ValidationError``, as before.
    """
    try:
        return Settings()
    except ValidationError as exc:
        if any(error["loc"][:1] == ("database_url",) for error in exc.errors()):
            raise SystemExit(DATABASE_URL_MISSING) from None
        raise


# Read once, at import. The server (app.main, through app.db.engine), the
# migration runner (app.db.migrate) and Alembic (alembic/env.py) all import
# this module before they touch a database, so each of them stops here
# without a URL, before an engine exists.
settings = load_settings()
