"""The replenisher fills the pool to its configured size and warms the
configured minimum, and the database and Fly agree on every machine."""

from harness import APP, DESIRED, DOMAIN, KEY_A, WARM_MIN, history_states, ip_of


def test_replenisher_fills_the_pool(settled, db, fly):
    rows = settled["rows"]
    assert len(rows) == DESIRED
    assert len(settled["hot"]) == WARM_MIN
    assert len(settled["cold"]) == DESIRED - WARM_MIN

    browser_ip = ip_of("fakebrowser")
    for row in rows:
        machine = fly.machine(row["id"])
        assert machine["name"].startswith("browser-")
        assert row["fly_app"] == APP
        assert machine["private_ip"] == browser_ip == row["ip"]
        assert machine["cordoned"] is False
        # Set up as the replenisher documents: booted, stopped, DOMAIN set
        # with skip_launch, and only then cold.
        assert machine["config"]["env"]["DOMAIN"] == f"{row['id']}.{DOMAIN}"
        states = history_states(machine)
        assert "stopped" in states, states
        reasons = [t["to_state"] for t in db.transitions(row["id"])]
        assert reasons[:2] == ["provisioning", "cold"], reasons


def test_creation_used_the_documented_calls(settled, fly):
    calls = fly.calls()
    creates = [c for c in calls if c["endpoint"] == "create"]
    assert creates, "no create call"
    body = creates[0]["body"]
    assert body["config"]["restart"] == {"policy": "no"}
    assert body["config"]["auto_destroy"] is False
    assert body["config"]["guest"]["cpu_kind"] == "shared"
    assert body["config"]["services"][0]["internal_port"] == 3000
    updates = [c for c in calls if c["endpoint"] == "update"]
    assert updates and all(c["body"].get("skip_launch") is True for c in updates)
    stops = [c for c in calls if c["endpoint"] == "stop"]
    assert stops and all(c["body"] == {"timeout": "10s"} for c in stops)
    # The documented way to confirm a stop is to read the machine; the wait
    # endpoint is never asked for "stopped".
    waits = [c for c in calls if c["endpoint"] == "wait"]
    assert all(c["query"].get("state") == "started" for c in waits)


def test_pool_status_matches_the_database(settled, control):
    r = control.get("/pool/status", KEY_A)
    assert r.status_code == 200
    status = r.json()
    assert status["total"] == DESIRED
    assert status["hot"] == WARM_MIN
    assert status["cold"] == DESIRED - WARM_MIN
    assert status["paused"] is False
