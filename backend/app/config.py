"""Application configuration via pydantic-settings."""

import os
from pydantic import Field
from pydantic_settings import BaseSettings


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

    # Database
    database_url: str = "postgresql+asyncpg://localhost/fleet"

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


settings = Settings()
