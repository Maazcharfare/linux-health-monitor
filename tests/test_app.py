"""
Test suite for the Linux Health Monitor backend.

Runs against a throwaway SQLite file so your real metrics.db is untouched.

    pip install pytest
    pytest -q                 # from the project root
    pytest -q -v              # verbose
"""

from __future__ import annotations

import importlib
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


@pytest.fixture()
def make_client(tmp_path, monkeypatch):
    """
    Factory: build a TestClient bound to a throwaway database.

    Settings are instantiated at import time, so the module must be reloaded
    *after* the environment is patched for env overrides to take effect.
    """
    counter = {"n": 0}

    def _factory(**env_overrides):
        counter["n"] += 1
        db_path = tmp_path / f"test_metrics_{counter['n']}.db"
        defaults = {
            "DB_PATH": str(db_path),
            "ALERT_COOLDOWN_SECONDS": "0",   # deterministic alert counts by default
            "CPU_THRESHOLD": "80",
            "RAM_THRESHOLD": "85",
            "DISK_THRESHOLD": "90",
            "TELEGRAM_BOT_TOKEN": "",
            "TELEGRAM_CHAT_ID": "",
        }
        for key, value in {**defaults, **env_overrides}.items():
            monkeypatch.setenv(key, str(value))

        import backend.app as app_module
        importlib.reload(app_module)     # re-read Settings from patched env
        client = TestClient(app_module.app)
        client.__enter__()               # run lifespan -> init_db
        client.app_module = app_module
        client.db_path = db_path
        return client

    yield _factory


@pytest.fixture()
def client(make_client):
    """Default client: cooldown disabled so alert assertions are deterministic."""
    return make_client()


SAMPLE = {
    "hostname": "test-host",
    "cpu": {"usage_percent": 12.5, "cores": 4},
    "memory": {"total_mb": 8192, "used_mb": 2048, "usage_percent": 25.0},
    "disk": {"usage_percent": 42.0, "total_gb": 100.0},
    "uptime": {"seconds": 9300, "human": "2h 35m"},
    "load_average": {"one": 0.4, "five": 0.3, "fifteen": 0.2},
    "top_processes": [
        {"pid": 111, "name": "postgres", "cpu_percent": 22.5, "mem_percent": 15.0},
        {"pid": 222, "name": "nginx", "cpu_percent": 3.1, "mem_percent": 0.9},
    ],
    "services": {"cron": "active", "ssh": "active", "docker": "not-installed"},
}


def spike_payload(cpu=95.0, ram=95.0, disk=95.0, host="test-host"):
    return {
        "hostname": host,
        "cpu": {"usage_percent": cpu, "cores": 4},
        "memory": {"total_mb": 8192, "used_mb": int(8192 * ram / 100), "usage_percent": ram},
        "disk": {"usage_percent": disk},
    }


# ---------------------------------------------------------------- schema ----
def test_database_initialised_with_both_tables(client):
    with sqlite3.connect(client.db_path) as conn:
        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )}
    assert {"metrics", "alerts"} <= tables


# ----------------------------------------------------------------- ingest ---
def test_ingest_valid_snapshot(client):
    res = client.post("/api/metrics", json=SAMPLE)
    assert res.status_code == 201
    body = res.json()
    assert body["status"] == "ok"
    assert body["alerts_created"] == 0


def test_latest_is_empty_on_first_boot(client):
    """Empty DB must return a well-formed payload, not a 404 or crash."""
    res = client.get("/api/metrics/latest")
    assert res.status_code == 200
    body = res.json()
    assert body["status"] == "empty"
    assert body["metric"] is None
    assert body["alerts"] == []
    assert body["thresholds"]["cpu"] == 80


def test_latest_returns_most_recent(client):
    client.post("/api/metrics", json=SAMPLE)
    newer = dict(SAMPLE, cpu={"usage_percent": 33.0, "cores": 4})
    client.post("/api/metrics", json=newer)
    body = client.get("/api/metrics/latest").json()
    assert body["metric"]["cpu"]["usage_percent"] == 33.0
    assert body["metric"]["memory"]["total_mb"] == 8192


def test_nested_roundtrip_of_processes_and_services(client):
    client.post("/api/metrics", json=SAMPLE)
    metric = client.get("/api/metrics/latest").json()["metric"]
    assert metric["top_processes"][0]["name"] == "postgres"
    assert metric["top_processes"][0]["cpu_percent"] == 22.5
    assert metric["services"]["docker"] == "not-installed"
    assert metric["uptime"]["human"] == "2h 35m"


def test_minimal_payload_uses_defaults(client):
    res = client.post("/api/metrics", json={})
    assert res.status_code == 201
    metric = client.get("/api/metrics/latest").json()["metric"]
    assert metric["hostname"] == "unknown"
    assert metric["cpu"]["usage_percent"] == 0


def test_invalid_cpu_percentage_rejected(client):
    res = client.post("/api/metrics", json={"cpu": {"usage_percent": 240}})
    assert res.status_code == 422


def test_ram_used_clamped_to_total(client):
    payload = dict(SAMPLE, memory={"total_mb": 1000, "used_mb": 9000, "usage_percent": 50})
    client.post("/api/metrics", json=payload)
    metric = client.get("/api/metrics/latest").json()["metric"]
    assert metric["memory"]["used_mb"] == 1000


def test_malformed_json_rejected(client):
    res = client.post(
        "/api/metrics", content="{nope", headers={"Content-Type": "application/json"}
    )
    assert res.status_code == 422


# ---------------------------------------------------------------- alerts ----
def test_cpu_breach_creates_alert(client):
    res = client.post("/api/metrics", json=spike_payload(cpu=91, ram=10, disk=10))
    assert res.json()["alerts_created"] == 1
    assert res.json()["alerts"][0]["metric"] == "cpu"
    latest = client.get("/api/metrics/latest").json()
    assert any(a["metric"] == "cpu" for a in latest["alerts"])


def test_all_three_thresholds_breached(client):
    res = client.post("/api/metrics", json=spike_payload())
    assert res.json()["alerts_created"] == 3
    metrics = {a["metric"] for a in res.json()["alerts"]}
    assert metrics == {"cpu", "ram", "disk"}


def test_no_alert_at_exact_threshold(client):
    """Thresholds are exclusive: 80.0% does not breach an 80% rule."""
    res = client.post("/api/metrics", json=spike_payload(cpu=80, ram=85, disk=90))
    assert res.json()["alerts_created"] == 0


def test_alert_summary_counts_criticals(client):
    client.post("/api/metrics", json=spike_payload())
    summary = client.get("/api/metrics/latest").json()["alert_summary"]
    assert summary["total"] == 3
    assert summary["critical"] == 2      # cpu + ram; disk is a warning


def test_cooldown_suppresses_duplicate_alerts(make_client):
    client = make_client(ALERT_COOLDOWN_SECONDS=300)
    first = client.post("/api/metrics", json=spike_payload(cpu=95, ram=10, disk=10))
    second = client.post("/api/metrics", json=spike_payload(cpu=96, ram=10, disk=10))
    assert first.json()["alerts_created"] == 1
    assert second.json()["alerts_created"] == 0


def test_cooldown_is_scoped_per_host(make_client):
    client = make_client(ALERT_COOLDOWN_SECONDS=300)
    a = client.post("/api/metrics", json=spike_payload(cpu=95, ram=10, disk=10, host="host-a"))
    b = client.post("/api/metrics", json=spike_payload(cpu=95, ram=10, disk=10, host="host-b"))
    assert a.json()["alerts_created"] == 1
    assert b.json()["alerts_created"] == 1


# --------------------------------------------------------------- history ----
def test_history_is_chronological(client):
    for cpu in (10, 20, 30):
        client.post("/api/metrics", json=spike_payload(cpu=cpu, ram=10, disk=10))
    data = client.get("/api/metrics/history?limit=10").json()["data"]
    assert [p["cpu"] for p in data] == [10, 20, 30]


def test_history_respects_limit(client):
    for _ in range(5):
        client.post("/api/metrics", json=SAMPLE)
    body = client.get("/api/metrics/history?limit=2").json()
    assert body["count"] == 2
    assert len(body["data"]) == 2


def test_history_limit_is_clamped(client):
    body = client.get("/api/metrics/history?limit=999999").json()
    assert body["limit"] == 1000


def test_history_empty_database(client):
    body = client.get("/api/metrics/history?limit=30").json()
    assert body["data"] == []
    assert body["count"] == 0


# --------------------------------------------------------- simulate spike ---
def test_simulate_spike_creates_alerts(client):
    res = client.post("/api/simulate-spike")
    assert res.status_code == 201
    body = res.json()
    assert body["simulated"]["cpu"] > 80
    assert body["alerts_created"] >= 1


def test_simulate_spike_shows_in_dashboard(client):
    client.post("/api/simulate-spike")
    latest = client.get("/api/metrics/latest").json()
    assert latest["metric"] is not None
    assert latest["metric"]["cpu"]["usage_percent"] > 80
    assert len(latest["alerts"]) >= 1


# ------------------------------------------------------------ misc routes ---
def test_health_endpoint(client):
    body = client.get("/api/health").json()
    assert body["status"] == "ok"
    assert body["telegram_enabled"] is False


def test_dashboard_served(client):
    res = client.get("/")
    assert res.status_code == 200
    assert "text/html" in res.headers["content-type"]
    assert "Simulate Load Spike" in res.text


def test_alert_list_endpoint(client):
    client.post("/api/metrics", json=spike_payload())
    body = client.get("/api/alerts?limit=10").json()
    assert body["count"] == 3


# -------------------------------------------------- collector integration ---
COLLECTOR = PROJECT_ROOT / "collector" / "collect_metrics.sh"


@pytest.mark.skipif(not COLLECTOR.exists(), reason="collector missing")
def test_collector_emits_valid_json():
    """--dry-run must always print parseable JSON with every required field."""
    result = subprocess.run(
        ["bash", str(COLLECTOR), "--dry-run"],
        capture_output=True, text=True, timeout=60,
    )
    assert result.returncode == 0, result.stderr
    payload = json.loads(result.stdout)
    for key in ("hostname", "timestamp", "cpu", "memory", "disk",
                "uptime", "load_average", "top_processes", "services"):
        assert key in payload, f"missing key: {key}"
    assert 0 <= payload["cpu"]["usage_percent"] <= 100
    assert 0 <= payload["memory"]["usage_percent"] <= 100
    assert 0 <= payload["disk"]["usage_percent"] <= 100
    assert isinstance(payload["top_processes"], list)
    assert len(payload["top_processes"]) <= 5
    assert isinstance(payload["services"], dict)


@pytest.mark.skipif(not COLLECTOR.exists(), reason="collector missing")
def test_collector_writes_fallback_when_api_down(tmp_path):
    """An unreachable API must persist the payload locally and exit non-zero."""
    fallback = tmp_path / "fallback.json"
    result = subprocess.run(
        ["bash", str(COLLECTOR)],
        capture_output=True, text=True, timeout=60,
        env={
            **os.environ,
            "API_URL": "http://127.0.0.1:9/api/metrics",
            "CURL_TIMEOUT": "1",
            "FALLBACK_FILE": str(fallback),
        },
    )
    assert result.returncode == 1
    assert fallback.exists()
    payload = json.loads(fallback.read_text())
    assert "cpu" in payload and "memory" in payload
