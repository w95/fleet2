"""The proxy's answers when the browser machine cannot be reached."""

import pytest

from harness import KEY_A, proxy_get, wait_until

pytestmark = pytest.mark.disruptive


@pytest.fixture
def browser_down(docker, browser):
    docker.stop("fakebrowser", timeout=2)
    yield
    docker.start("fakebrowser")
    wait_until(lambda: browser.http.get("/_fake/health").status_code == 200, 30,
               what="the fake browser is back")


@pytest.mark.xfail(strict=True, reason=(
    "F5: the proxy's 502 carries Go's dial error, naming the Flycast address "
    "and the resolver (proxy/main.go ErrorHandler: 'proxy error: ' + err.Error())"))
def test_an_unreachable_machine_answers_502_without_internals(settled, control, browser_down):
    s = control.create_ok(KEY_A, ttl=300)
    r = proxy_get(s["id"], "/")
    assert r.status_code == 502
    for internal in ("fakebrowser", "3000", "dial", "lookup", "127.0.0.11"):
        assert internal not in r.text, r.text
