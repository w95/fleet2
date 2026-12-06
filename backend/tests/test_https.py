"""HTTPS on the control plane: the HSTS header on every response, and the
deploy configuration that lets force_https be turned on."""

import pathlib
import tomllib

import pytest
from httpx import ASGITransport, AsyncClient

from app.main import HSTS_HEADER, app

ROOT = pathlib.Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("path", ["/health", "/api/ui/dashboard", "/sessions/none", "/no-such-page"])
async def test_every_response_carries_hsts(path):
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(path)

    assert response.headers["strict-transport-security"] == HSTS_HEADER


def test_hsts_is_a_year_without_subdomains_or_preload():
    assert HSTS_HEADER == "max-age=31536000"


def test_the_control_plane_forces_https():
    config = tomllib.loads((ROOT / "fly.toml").read_text())
    assert config["http_service"]["force_https"] is True


def test_the_proxy_does_not_reach_the_control_plane_over_flycast():
    """Fly: "Don't use force_https; Flycast is HTTP-only." Before force_https
    can be turned on for the control plane, the proxy must use the private
    network instead."""
    config = tomllib.loads((ROOT / "proxy" / "fly.toml").read_text())
    backend = config["env"]["BACKEND_URL"]
    assert "flycast" not in backend
    assert backend == "http://fleet-control.internal:8080"


def test_the_image_runs_the_dual_stack_entry_point():
    dockerfile = (ROOT / "backend" / "Dockerfile").read_text()
    cmd = [line for line in dockerfile.splitlines() if line.startswith("CMD ")]
    assert cmd and cmd[-1] == 'CMD ["python", "-m", "app.serve"]'


def test_the_socket_accepts_ipv6_and_ipv4():
    """<app>.internal resolves to IPv6 addresses only; the public service may
    connect over IPv4. One socket must take both."""
    import socket

    from app.serve import dual_stack_socket

    sock = dual_stack_socket(0)
    try:
        sock.listen()
        port = sock.getsockname()[1]
        if sock.family == socket.AF_INET6:
            assert sock.getsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY) == 0
            targets = [("::1", socket.AF_INET6), ("127.0.0.1", socket.AF_INET)]
        else:  # pragma: no cover - a host without IPv6
            targets = [("127.0.0.1", socket.AF_INET)]
        for host, family in targets:
            with socket.socket(family, socket.SOCK_STREAM) as client:
                client.settimeout(2)
                client.connect((host, port))
                accepted, _ = sock.accept()
                accepted.close()
    finally:
        sock.close()
