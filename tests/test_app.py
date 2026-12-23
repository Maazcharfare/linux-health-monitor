"""
Test suite for the Linux Health Monitor backend.

Runs against a throwaway SQLite file so your real metrics.db is untouched.

    pip install pytest
    pytest -q                 # from the project root
    pytest -q -v              # verbose
"""

from __future__ import annotations

import csv
import html
import importlib
import io
import json
import os
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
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
            "RETENTION_DAYS": "30",
            "HOST_DOWN_SECONDS": "0",        # enabled explicitly by host-down tests
            "CPU_THRESHOLD": "80",
            "RAM_THRESHOLD": "85",
            "DISK_THRESHOLD": "90",
            "HISTORY_LIMIT_MAX": "1000",
            "API_KEY": "",
            "CORS_ORIGIN": "http://localhost:8000",
            "TELEGRAM_BOT_TOKEN": "",
            "TELEGRAM_CHAT_ID": "",
        }
        for key, value in {**defaults, **env_overrides}.items():
            monkeypatch.setenv(key, str(value))

        import backend.app as app_module
        importlib.reload(app_module)     # re-read Settings from patched env
        client = stack.enter_context(TestClient(app_module.app))  # lifespan -> init_db
        client.db_path = db_path
        return client

    with ExitStack() as stack:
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


@pytest.mark.parametrize("path", ["/api/metrics", "/api/simulate-spike"])
def test_post_requires_configured_api_key(make_client, path):
    client = make_client(API_KEY="test-key")
    assert client.post(path, json=SAMPLE).status_code == 401
    assert client.post(path, json=SAMPLE, headers={"X-API-Key": "wrong"}).status_code == 401
    assert client.get("/api/metrics/latest").json()["status"] == "empty"
    assert client.post(path, json=SAMPLE, headers={"X-API-Key": "test-key"}).status_code == 201


def test_cors_preflight_allows_only_configured_origin(make_client):
    origin = "https://monitor.example.test"
    client = make_client(API_KEY="test-key", CORS_ORIGIN=origin)
    headers = {
        "Origin": origin,
        "Access-Control-Request-Method": "POST",
        "Access-Control-Request-Headers": "Content-Type, X-API-Key",
    }
    allowed = client.options("/api/metrics", headers=headers)
    assert allowed.status_code == 200
    assert allowed.headers["access-control-allow-origin"] == origin
    assert allowed.headers["access-control-allow-methods"] == "GET, POST"

    blocked = client.options("/api/metrics", headers={**headers, "Origin": "http://localhost:8000"})
    assert blocked.status_code == 400
    assert "access-control-allow-origin" not in blocked.headers


@pytest.mark.parametrize("field,items", [
    ("top_processes", SAMPLE["top_processes"][:1] * 51),
    ("services", {f"service-{i}": "active" for i in range(51)}),
])
def test_metric_collection_length_limits(client, field, items):
    at_limit = items[:50] if isinstance(items, list) else dict(list(items.items())[:50])
    base = {"cpu": {}, "memory": {}, "disk": {}}
    assert client.post("/api/metrics", json={**base, field: at_limit}).status_code == 201

    response = client.post("/api/metrics", json={**base, field: items})
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["body", field]


def test_empty_payload_rejected(client):
    response = client.post("/api/metrics", json={})
    assert response.status_code == 422


def test_unknown_top_level_field_rejected(client):
    response = client.post("/api/metrics", json=dict(SAMPLE, typo_field=1))
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["body", "typo_field"]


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
    res = client.post("/api/metrics", json={"cpu": {}, "memory": {}, "disk": {}})
    assert res.status_code == 201
    metric = client.get("/api/metrics/latest").json()["metric"]
    assert metric["hostname"] == "unknown"
    assert metric["cpu"]["usage_percent"] == 0


def test_invalid_cpu_percentage_rejected(client):
    payload = {"cpu": {"usage_percent": 240}, "memory": {}, "disk": {}}
    res = client.post("/api/metrics", json=payload)
    assert res.status_code == 422


def test_far_future_timestamp_clamped_to_server_time(client):
    future = (datetime.now(timezone.utc) + timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    res = client.post("/api/metrics", json=dict(SAMPLE, timestamp=future))
    assert res.status_code == 201
    stored = client.get("/api/metrics/latest").json()["metric"]["timestamp"]
    parsed = datetime.fromisoformat(stored.replace("Z", "+00:00"))
    assert abs((datetime.now(timezone.utc) - parsed).total_seconds()) < 60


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


def test_custom_thresholds_control_alerts_and_readout(make_client):
    client = make_client(CPU_THRESHOLD=40.25, RAM_THRESHOLD=65.5, DISK_THRESHOLD=75)
    expected = {"cpu": 40.25, "ram": 65.5, "disk": 75}
    latest = client.get("/api/metrics/latest").json()
    assert latest["status"] == "empty"
    assert latest["thresholds"] == expected

    boundary = client.post("/api/metrics", json=spike_payload(cpu=40.25, ram=65.5, disk=75))
    assert boundary.status_code == 201
    assert boundary.json()["alerts"] == []

    breach = client.post("/api/metrics", json=spike_payload(cpu=40.26, ram=65.51, disk=75.01))
    assert breach.status_code == 201
    assert {a["metric"]: a["threshold"] for a in breach.json()["alerts"]} == expected
    assert "threshold 40.25%" in breach.json()["alerts"][0]["message"]
    assert client.get("/api/metrics/latest").json()["thresholds"] == expected


@pytest.mark.parametrize("invalid", ["oops", "nan", "inf", "-1", "101"])
def test_invalid_threshold_falls_back_to_default(make_client, invalid):
    client = make_client(CPU_THRESHOLD=invalid)
    assert client.get("/api/metrics/latest").json()["thresholds"]["cpu"] == 80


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


def test_concurrent_ingest_only_alerts_once(make_client):
    client = make_client(ALERT_COOLDOWN_SECONDS=300)
    payload = spike_payload(cpu=95, ram=10, disk=10)
    with ThreadPoolExecutor(max_workers=4) as executor:
        responses = list(executor.map(lambda _: client.post("/api/metrics", json=payload), range(4)))
    assert all(response.status_code == 201 for response in responses)
    assert sorted(response.json()["alerts_created"] for response in responses) == [0, 0, 0, 1]
    assert client.get("/api/alerts").json()["count"] == 1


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


def test_history_filters_by_hostname(client):
    for host, cpu in (("host-a", 10), ("host-b", 20), ("host-a", 30)):
        payload = spike_payload(cpu=cpu, ram=10, disk=10, host=host)
        assert client.post("/api/metrics", json=payload).status_code == 201
    body = client.get("/api/metrics/history", params={"hostname": "host-a"}).json()
    assert body["count"] == 2
    assert [point["cpu"] for point in body["data"]] == [10, 30]
    assert [point["id"] for point in body["data"]]  # ids still present


# ----------------------------------------------------------------- export ---
EXPORT_COLUMNS = ["id", "timestamp", "cpu", "ram", "disk", "load_1", "hostname"]
EXPORT_PATH = "/api/metrics/export"


def test_csv_export_downloads_recent_samples_in_time_order(client):
    base = datetime.now(timezone.utc) - timedelta(days=1)
    for index, hostname in [(3, 'worker,"b"'), (1, "old"), (2, "newer")]:
        timestamp = (base + timedelta(minutes=index)).strftime("%Y-%m-%dT%H:%M:%SZ")
        payload = dict(SAMPLE, timestamp=timestamp, hostname=hostname)
        assert client.post("/api/metrics", json=payload).status_code == 201

    response = client.get(EXPORT_PATH, params={"format": "csv", "limit": 2})
    assert response.status_code == 200
    assert response.headers["content-type"] == "text/csv; charset=utf-8"
    assert response.headers["content-disposition"] == 'attachment; filename="metrics.csv"'
    reader = csv.DictReader(io.StringIO(response.text))
    assert reader.fieldnames == EXPORT_COLUMNS
    expected_newer = (base + timedelta(minutes=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
    expected_worker = (base + timedelta(minutes=3)).strftime("%Y-%m-%dT%H:%M:%SZ")
    assert [(r["hostname"], r["timestamp"], r["cpu"]) for r in reader] == [
        ("newer", expected_newer, "12.5"),
        ('worker,"b"', expected_worker, "12.5"),
    ]


def test_json_export_respects_configured_cap_and_breaks_timestamp_ties(make_client):
    client = make_client(HISTORY_LIMIT_MAX=2)
    hostname = "worker-01"
    timestamp = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    for cpu in (10, 20, 30):
        payload = dict(spike_payload(cpu=cpu, ram=15, disk=25, host=hostname), timestamp=timestamp)
        assert client.post("/api/metrics", json=payload).status_code == 201

    response = client.get(EXPORT_PATH, params={"format": "json", "limit": 5000})
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.headers["content-disposition"] == 'attachment; filename="metrics.json"'
    history = client.get("/api/metrics/history", params={"limit": 2}).json()
    assert [point["cpu"] for point in history["data"]] == [20, 30]
    assert response.json() == {
        **history,
        "data": [dict(point, hostname=hostname) for point in history["data"]],
    }


def test_empty_exports(client):
    response = client.get(EXPORT_PATH)
    assert response.status_code == 200
    assert list(csv.reader(io.StringIO(response.text))) == [EXPORT_COLUMNS]

    response = client.get(EXPORT_PATH, params={"format": "json"})
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "count": 0, "limit": 100, "data": []}


def test_csv_treats_formula_like_hostname_as_text(client):
    hostname = "=1+1"
    assert client.post("/api/metrics", json=dict(SAMPLE, hostname=hostname)).status_code == 201
    response = client.get(EXPORT_PATH)
    assert response.status_code == 200
    assert next(csv.DictReader(io.StringIO(response.text)))["hostname"] == "'" + hostname


def test_export_rejects_unsupported_format(client):
    assert client.get(EXPORT_PATH, params={"format": "xml"}).status_code == 422


# --------------------------------------------------------- simulate spike ---
def test_simulate_spike_creates_alerts(client):
    res = client.post("/api/simulate-spike")
    assert res.status_code == 201
    body = res.json()
    assert body["simulated"]["cpu"] > 80
    assert body["alerts_created"] >= 1


@pytest.mark.parametrize("seed_host", [False, True])
def test_repeated_spikes_reuse_the_same_hostname(client, seed_host):
    if seed_host:
        assert client.post("/api/metrics", json=SAMPLE).status_code == 201
    expected = (SAMPLE["hostname"] if seed_host else "simulated-host") + "-spike"
    for _ in range(3):
        response = client.post("/api/simulate-spike")
        assert response.status_code == 201
        assert response.json()["simulated"]["hostname"] == expected


def test_simulated_spike_respects_high_custom_thresholds(make_client):
    client = make_client(CPU_THRESHOLD=99.99, RAM_THRESHOLD=100, DISK_THRESHOLD=99.9)
    response = client.post("/api/simulate-spike")
    assert response.status_code == 201
    assert {a["metric"] for a in response.json()["alerts"]} == {"cpu", "disk"}
    assert all(response.json()["simulated"][key] <= 100 for key in ("cpu", "ram", "disk"))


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
    assert 'href="/api/metrics/export?format=csv"' in res.text


def test_alert_list_endpoint(client):
    client.post("/api/metrics", json=spike_payload())
    body = client.get("/api/alerts?limit=10").json()
    assert body["count"] == 3


def test_health_does_not_expose_db_path(client):
    body = client.get("/api/health").json()
    assert "database" not in body
    assert "db_path" not in body
    assert str(client.db_path) not in json.dumps(body)


def test_ack_alert_endpoint_and_auth(make_client):
    client = make_client(API_KEY="test-key")
    headers = {"X-API-Key": "test-key"}
    res = client.post(
        "/api/metrics",
        json=spike_payload(cpu=95, ram=10, disk=10),
        headers=headers,
    )
    alert_id = res.json()["alerts"][0]["id"]

    assert client.post(f"/api/alerts/{alert_id}/ack").status_code == 401
    ack = client.post(f"/api/alerts/{alert_id}/ack", headers=headers)
    assert ack.status_code == 200
    assert ack.json()["acknowledged"] is True
    assert ack.json()["alert"]["acknowledged"] is True

    with sqlite3.connect(client.db_path) as conn:
        assert conn.execute(
            "SELECT acknowledged FROM alerts WHERE id = ?", (alert_id,)
        ).fetchone()[0] == 1

    missing = client.post("/api/alerts/999999/ack", headers=headers)
    assert missing.status_code == 404


def test_telegram_escapes_dynamic_html(make_client, monkeypatch):
    client = make_client(TELEGRAM_BOT_TOKEN="token", TELEGRAM_CHAT_ID="123")
    import backend.app as app_module

    captured = {}

    class FakeResponse:
        status_code = 200
        text = ""

        def json(self):
            return {"ok": True}

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def post(self, url, json=None):
            captured["text"] = json["text"]
            return FakeResponse()

    monkeypatch.setattr(app_module.httpx, "AsyncClient", FakeAsyncClient)
    hostname = "<b>bad&host</b>"
    res = client.post(
        "/api/metrics",
        json=spike_payload(cpu=95, ram=10, disk=10, host=hostname),
    )
    assert res.status_code == 201
    assert html.escape(hostname) in captured["text"]
    assert hostname not in captured["text"]


def test_retention_prunes_old_metrics_and_alerts(make_client):
    client = make_client(RETENTION_DAYS=30)
    old_ts = (datetime.now(timezone.utc) - timedelta(days=45)).strftime("%Y-%m-%dT%H:%M:%SZ")
    with sqlite3.connect(client.db_path) as conn:
        cursor = conn.execute(
            """INSERT INTO metrics (hostname, collected_at, cpu_percent, ram_percent, disk_percent)
               VALUES (?, ?, ?, ?, ?)""",
            ("old-host", old_ts, 10, 10, 10),
        )
        old_metric_id = cursor.lastrowid
        conn.execute(
            """INSERT INTO alerts (metric_id, hostname, metric, value, threshold, message, severity, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (old_metric_id, "old-host", "cpu", 99, 80, "old alert", "critical", old_ts),
        )
        conn.commit()

    assert client.post("/api/metrics", json=SAMPLE).status_code == 201

    with sqlite3.connect(client.db_path) as conn:
        hosts = {row[0] for row in conn.execute("SELECT hostname FROM metrics")}
        messages = {row[0] for row in conn.execute("SELECT message FROM alerts")}
    assert "old-host" not in hosts
    assert "test-host" in hosts
    assert "old alert" not in messages


def test_host_down_alert_respects_cooldown(make_client):
    client = make_client(HOST_DOWN_SECONDS=60, ALERT_COOLDOWN_SECONDS=300)
    old_ts = (datetime.now(timezone.utc) - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    with sqlite3.connect(client.db_path) as conn:
        conn.execute(
            """INSERT INTO metrics (hostname, collected_at, cpu_percent, ram_percent, disk_percent)
               VALUES (?, ?, ?, ?, ?)""",
            ("stale-host", old_ts, 1, 1, 1),
        )
        conn.commit()

    health = client.get("/api/health").json()
    assert health["alerts_stored"] == 1
    down = [
        alert for alert in client.get("/api/alerts?hours=24").json()["data"]
        if alert["metric"] == "host_down"
    ]
    assert len(down) == 1
    assert down[0]["hostname"] == "stale-host"

    # Second check inside the cooldown window must not duplicate the alert.
    client.get("/api/health")
    down = [
        alert for alert in client.get("/api/alerts?hours=24").json()["data"]
        if alert["metric"] == "host_down"
    ]
    assert len(down) == 1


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
