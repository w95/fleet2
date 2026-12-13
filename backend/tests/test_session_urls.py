"""The URLs a new session is answered with.

``viewer_url`` is Steel's live viewer page, ``/v1/sessions/debug``: the
pinned Steel image has no ``/viewer`` route (it answers 404, ``Route
GET:/viewer not found``). Verified on a live machine through the proxy on
13 December 2026."""

from unittest.mock import MagicMock

import pytest

from app.config import settings
from app.services.pool_manager import VIEWER_PATH, PoolManager
from app.services.proxy_service import ProxyService


def urls(session_id: str) -> dict:
    svc = MagicMock()
    return PoolManager(svc, MagicMock(), ProxyService(svc))._session_urls(session_id)


def test_the_viewer_is_steels_debug_page():
    assert VIEWER_PATH == "/v1/sessions/debug"


def test_with_the_proxy_domain_every_url_is_the_sessions_own(monkeypatch):
    monkeypatch.setattr(settings, "browser_proxy_domain", "example.test")
    assert urls("abc123") == {
        "websocket_url": "wss://abc123.example.test",
        "viewer_url": "https://abc123.example.test/v1/sessions/debug",
        "proxy_url": "https://abc123.example.test",
    }


def test_local_development_uses_the_browser_apps_url(monkeypatch):
    monkeypatch.setattr(settings, "browser_proxy_domain", "")
    monkeypatch.setattr(settings, "fly_browser_app", "fleet-browsers")
    assert urls("abc123") == {
        "websocket_url": "wss://fleet-browsers.fly.dev",
        "viewer_url": "https://fleet-browsers.fly.dev/v1/sessions/debug",
        "proxy_url": "https://fleet-browsers.fly.dev",
    }


@pytest.mark.parametrize("domain", ["example.test", ""])
def test_no_url_points_at_a_viewer_route(monkeypatch, domain):
    monkeypatch.setattr(settings, "browser_proxy_domain", domain)
    assert not urls("abc123")["viewer_url"].endswith("/viewer")
