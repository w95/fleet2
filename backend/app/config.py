"""Application configuration via pydantic-settings."""

import ipaddress
import os
import re
from urllib.parse import urlsplit

from pydantic import Field, ValidationError, field_validator
from pydantic_settings import BaseSettings

# The one line a process prints when it cannot start for want of a database
# URL. It names the variable and the form of its value, never a value.
DATABASE_URL_MISSING = (
    "DATABASE_URL is not set or is empty: set it, in the environment or in a .env file in the "
    "working directory, to the database's URL "
    "(postgresql+asyncpg://USER:PASSWORD@HOST:PORT/DATABASE)"
)


_DEFAULT_PORTS = {"http": 80, "https": 443}
_HOST_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?")


def canonical_origin(origin: str) -> str | None:
    """The origin as a browser serialises it in an ``Origin`` header, or
    None if ``origin`` does not name one.

    Browsers send scheme and host in lowercase, an IPv6 address compressed,
    no trailing dot, no userinfo, path, query or fragment, and no port when
    it is the scheme's default. Starlette compares origins as exact strings,
    so a configured origin in any other form would never match.
    """
    try:
        parts = urlsplit(origin)
        port = parts.port
    except ValueError:
        # An unparseable netloc, or a port that is not a number in range.
        return None
    scheme = parts.scheme.lower()
    host = parts.hostname
    if scheme not in _DEFAULT_PORTS or not host or port == 0:
        return None
    if parts.netloc.startswith("[") or ":" in host:
        try:
            host = f"[{ipaddress.IPv6Address(host).compressed}]"
        except ValueError:
            return None
    else:
        try:
            host = host.encode("idna").decode("ascii").lower()
        except UnicodeError:
            return None
        host = host.rstrip(".")
        if not all(_HOST_LABEL.fullmatch(label) for label in host.split(".")):
            return None
    if port is not None and port != _DEFAULT_PORTS[scheme]:
        return f"{scheme}://{host}:{port}"
    return f"{scheme}://{host}"


def parse_origins(value: str) -> list[str]:
    """The origins in a comma-separated list. Raises ValueError for ``*``
    (any origin), ``null`` (sandboxed frames and local files), anything that
    is not an origin, and an origin not written the way browsers send it
    (the message gives that form)."""
    origins = [o.strip() for o in value.split(",") if o.strip()]
    for origin in origins:
        if "*" in origin:
            raise ValueError(
                f"CORS_ALLOWED_ORIGINS must list exact origins; {origin!r} would "
                f"allow any site to call the API from a browser"
            )
        if origin.lower() == "null":
            raise ValueError(
                "CORS_ALLOWED_ORIGINS must not contain 'null': sandboxed frames "
                "and local files send it, so it would allow any of them"
            )
        canonical = canonical_origin(origin)
        if canonical is None:
            raise ValueError(
                f"CORS_ALLOWED_ORIGINS: {origin!r} is not an origin; write it as "
                f"scheme://host[:port] (http or https), with no path or trailing slash"
            )
        if origin != canonical:
            raise ValueError(
                f"CORS_ALLOWED_ORIGINS: {origin!r} is not an origin as browsers "
                f"send it, so it would never match; write {canonical!r}"
            )
    return origins


class Settings(BaseSettings):
    # Fly.io
    fly_api_token: str = ""
    # Test only: the Machines API base URL, read from FLY_API_BASE_URL. The
    # end-to-end harness (e2e/) points it at its fake Fly. Empty, the
    # default, keeps the choice made in fly_api_base_url below. Never set it
    # on a deployment: the Fly API token is sent to whatever it names.
    fly_api_base_url_override: str = Field(default="", validation_alias="fly_api_base_url")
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

    # Origins whose pages may call the API from a browser (CORS), as a
    # comma-separated list of exact origins. Empty, the default: none. The
    # dashboard is served from the same origin and the public API is called
    # from servers, so nothing needs it.
    cors_allowed_origins: str = ""

    # Browser proxy (routes through Fly proxy app for local dev)
    browser_proxy_domain: str = ""  # e.g., "vibesite.app"

    # Whether the dead watcher probes the browsers of assigned machines and
    # ends a session whose browser stops answering (``dead_watcher.
    # probe_assigned``). False: no assigned machine is ever probed, as
    # before the probe existed.
    assigned_probe_enabled: bool = True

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

    @field_validator("cors_allowed_origins")
    @classmethod
    def _exact_origins_only(cls, value: str) -> str:
        # At startup: a wildcard would reopen the hole this setting closes,
        # so the process refuses to start rather than ignore it.
        parse_origins(value)
        return value

    @property
    def cors_origin_list(self) -> list[str]:
        return parse_origins(self.cors_allowed_origins)

    @property
    def running_on_fly(self) -> bool:
        """Whether this process is deployed on Fly (Fly sets FLY_APP_NAME)."""
        return bool(os.environ.get("FLY_APP_NAME"))

    @property
    def fly_api_base_url(self) -> str:
        """FLY_API_BASE_URL when it is set (tests only); otherwise the
        internal API when running on Fly, the external one elsewhere."""
        if self.fly_api_base_url_override:
            return self.fly_api_base_url_override.rstrip("/")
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
