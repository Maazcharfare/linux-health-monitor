"""
Linux Health Monitor - FastAPI backend.

Responsibilities
    * Create/upgrade the SQLite schema on startup (idempotent).
    * Ingest metric snapshots from the bash collector, validating the payload.
    * Evaluate configurable thresholds and record alerts.
    * Push alert notifications to Telegram when credentials are configured.
    * Serve the single-page dashboard and its JSON time-series API.

Run locally:
    uvicorn backend.app:app --host 0.0.0.0 --port 8000 --reload

Environment variables (see .env.example):
    DB_PATH, API_KEY, CORS_ORIGIN, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID,
    TELEGRAM_TIMEOUT, CPU_THRESHOLD, RAM_THRESHOLD, DISK_THRESHOLD,
    ALERT_COOLDOWN_SECONDS, RETENTION_DAYS, HOST_DOWN_SECONDS,
    MONITOR_INTERVAL_SECONDS
"""

from __future__ import annotations

import asyncio
import csv
import html
import io
import json
import logging
import os
import random
import sqlite3
from contextlib import asynccontextmanager, closing, suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path
from secrets import compare_digest
from typing import Any, Dict, List, Literal, Optional

import httpx
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator

# ---------------------------------------------------------------------------
# Bootstrap: environment + paths
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent          # .../backend
PROJECT_ROOT = BASE_DIR.parent                      # .../linux-health-monitor
FRONTEND_DIR = PROJECT_ROOT / "frontend"

load_dotenv(PROJECT_ROOT / ".env")                  # optional; silent when absent

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
)
log = logging.getLogger("health-monitor")


def _env_float(name: str, default: float) -> float:
    """Read a float env var, falling back safely on malformed input."""
    raw = os.getenv(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        return float(raw)
    except (TypeError, ValueError):
        log.warning("Invalid value for %s=%r; using default %s", name, raw, default)
        return default


def _env_int(name: str, default: int) -> int:
    return int(_env_float(name, float(default)))


def _env_positive_float(name: str, default: float) -> float:
    value = _env_float(name, default)
    if value <= 0:
        log.warning("%s must be positive; using default %s", name, default)
        return default
    return value


def _env_threshold(name: str, default: float) -> float:
    value = _env_float(name, default)
    if 0 <= value <= 100:
        return value
    log.warning("%s must be 0–100; using default %s", name, default)
    return default


class Settings:
    """Runtime configuration resolved once at import time."""

    DB_PATH: Path = Path(
        os.getenv("DB_PATH", str(PROJECT_ROOT / "metrics.db"))
    ).expanduser()

    CPU_THRESHOLD: float = _env_threshold("CPU_THRESHOLD", 80.0)
    RAM_THRESHOLD: float = _env_threshold("RAM_THRESHOLD", 85.0)
    DISK_THRESHOLD: float = _env_threshold("DISK_THRESHOLD", 90.0)

    # Suppress duplicate alerts for the same metric within this window so a
    # sustained high CPU does not spam one alert per second.
    ALERT_COOLDOWN_SECONDS: int = _env_int("ALERT_COOLDOWN_SECONDS", 300)

    TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    TELEGRAM_TIMEOUT: float = _env_float("TELEGRAM_TIMEOUT", 5.0)

    HISTORY_LIMIT_MAX: int = _env_int("HISTORY_LIMIT_MAX", 1000)
    # Rows older than this many days are pruned on startup and by the periodic
    # monitor task; ingest rejects older samples when > 0. <= 0 disables both.
    RETENTION_DAYS: int = _env_int("RETENTION_DAYS", 30)
    # Create a host_down alert when a host has not reported within this window.
    # A value of 0 disables host-down detection.
    HOST_DOWN_SECONDS: int = _env_int("HOST_DOWN_SECONDS", 180)
    # How often the background task checks for down hosts and prunes old data.
    MONITOR_INTERVAL_SECONDS: float = _env_positive_float("MONITOR_INTERVAL_SECONDS", 30.0)
    API_KEY: str = os.getenv("API_KEY", "")
    CORS_ORIGIN: str = os.getenv("CORS_ORIGIN", "http://localhost:8000")

    @property
    def thresholds(self) -> Dict[str, float]:
        return {"cpu": self.CPU_THRESHOLD, "ram": self.RAM_THRESHOLD, "disk": self.DISK_THRESHOLD}

    @property
    def telegram_enabled(self) -> bool:
        return bool(self.TELEGRAM_BOT_TOKEN and self.TELEGRAM_CHAT_ID)


settings = Settings()


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: Optional[datetime] = None) -> str:
    """Serialize to a second-precision UTC ISO string the frontend can parse."""
    return (dt or utcnow()).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------
SCHEMA = """
CREATE TABLE IF NOT EXISTS metrics (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    hostname        TEXT    NOT NULL DEFAULT 'unknown',
    collected_at    TEXT    NOT NULL,
    cpu_percent     REAL    NOT NULL DEFAULT 0,
    cpu_cores       INTEGER NOT NULL DEFAULT 1,
    ram_percent     REAL    NOT NULL DEFAULT 0,
    ram_used_mb     INTEGER NOT NULL DEFAULT 0,
    ram_total_mb    INTEGER NOT NULL DEFAULT 0,
    disk_percent    REAL    NOT NULL DEFAULT 0,
    load_1          REAL    NOT NULL DEFAULT 0,
    load_5          REAL    NOT NULL DEFAULT 0,
    load_15         REAL    NOT NULL DEFAULT 0,
    uptime_seconds  INTEGER NOT NULL DEFAULT 0,
    uptime_human    TEXT    NOT NULL DEFAULT '0m',
    top_processes   TEXT    NOT NULL DEFAULT '[]',
    services        TEXT    NOT NULL DEFAULT '{}',
    simulated       INTEGER NOT NULL DEFAULT 0,
    created_at      TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
);

CREATE INDEX IF NOT EXISTS idx_metrics_collected_at ON metrics (collected_at DESC);
CREATE INDEX IF NOT EXISTS idx_metrics_hostname ON metrics (hostname);

CREATE TABLE IF NOT EXISTS alerts (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    metric_id     INTEGER REFERENCES metrics(id) ON DELETE CASCADE,
    hostname      TEXT    NOT NULL DEFAULT 'unknown',
    metric        TEXT    NOT NULL,
    value         REAL    NOT NULL,
    threshold     REAL    NOT NULL,
    message       TEXT    NOT NULL,
    severity      TEXT    NOT NULL DEFAULT 'warning',
    acknowledged  INTEGER NOT NULL DEFAULT 0,
    notified      INTEGER NOT NULL DEFAULT 0,
    created_at    TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
);

CREATE INDEX IF NOT EXISTS idx_alerts_created_at ON alerts (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_metric ON alerts (metric, created_at DESC);
"""


def get_db() -> sqlite3.Connection:
    """
    Open a connection with WAL journaling (safe for a writer + readers),
    a busy timeout so concurrent collectors wait instead of erroring,
    and row access by column name.
    """
    settings.DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(settings.DB_PATH), timeout=10.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    conn.execute("PRAGMA busy_timeout=10000;")
    return conn


def init_db() -> None:
    """Create tables/indexes if missing, and migrate older DBs additively."""
    with closing(get_db()) as conn:
        conn.executescript(SCHEMA)
        # Additive migrations: older databases may miss newer alert columns.
        existing = {row["name"] for row in conn.execute("PRAGMA table_info(alerts)")}
        for column, ddl in (
            ("acknowledged", "ALTER TABLE alerts ADD COLUMN acknowledged INTEGER NOT NULL DEFAULT 0"),
            ("notified", "ALTER TABLE alerts ADD COLUMN notified INTEGER NOT NULL DEFAULT 0"),
            ("severity", "ALTER TABLE alerts ADD COLUMN severity TEXT NOT NULL DEFAULT 'warning'"),
        ):
            if column not in existing:
                log.info("Migrating alerts table: adding column %s", column)
                conn.execute(ddl)

        metric_cols = {row["name"] for row in conn.execute("PRAGMA table_info(metrics)")}
        if "cpu_cores" not in metric_cols:
            log.info("Migrating metrics table: adding column cpu_cores")
            conn.execute("ALTER TABLE metrics ADD COLUMN cpu_cores INTEGER NOT NULL DEFAULT 1")
        if "simulated" not in metric_cols:
            log.info("Migrating metrics table: adding column simulated")
            conn.execute("ALTER TABLE metrics ADD COLUMN simulated INTEGER NOT NULL DEFAULT 0")
        conn.commit()
    log.info("SQLite ready at %s", settings.DB_PATH)


def prune_old_data(conn: Optional[sqlite3.Connection] = None) -> Dict[str, int]:
    """
    Delete metrics and alerts older than RETENTION_DAYS.

    Pass an existing connection to run inside the caller's transaction;
    otherwise a connection is opened and committed here.
    """
    if settings.RETENTION_DAYS <= 0:
        return {"metrics_deleted": 0, "alerts_deleted": 0}

    cutoff = iso(utcnow() - timedelta(days=settings.RETENTION_DAYS))
    owns_conn = conn is None
    if conn is None:
        conn = get_db()
    try:
        if not conn.in_transaction:
            conn.execute("BEGIN IMMEDIATE")
        alerts_deleted = conn.execute(
            "DELETE FROM alerts WHERE created_at < ?", (cutoff,)
        ).rowcount
        metrics_deleted = conn.execute(
            "DELETE FROM metrics WHERE collected_at < ?", (cutoff,)
        ).rowcount
        if owns_conn:
            conn.commit()
    finally:
        if owns_conn:
            conn.close()

    if metrics_deleted or alerts_deleted:
        log.info(
            "Retention pruned %d metric row(s) and %d alert row(s) older than %s",
            metrics_deleted, alerts_deleted, cutoff,
        )
    return {"metrics_deleted": metrics_deleted, "alerts_deleted": alerts_deleted}


# ---------------------------------------------------------------------------
# Pydantic models (validation for incoming payloads)
# ---------------------------------------------------------------------------
class CPUBlock(BaseModel):
    model_config = ConfigDict(extra="forbid")

    usage_percent: float = Field(ge=0, le=100)
    cores: int = Field(default=1, ge=0, le=4096)


class MemoryBlock(BaseModel):
    model_config = ConfigDict(extra="forbid")

    total_mb: int = Field(default=0, ge=0)
    used_mb: int = Field(default=0, ge=0)
    usage_percent: float = Field(ge=0, le=100)

    @field_validator("used_mb")
    @classmethod
    def used_not_above_total(cls, v: int, info) -> int:
        total = info.data.get("total_mb", 0) or 0
        # Containers can report used > total during memory pressure/host skew.
        return min(v, total) if total else v


class DiskBlock(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mount: str = "/"
    usage_percent: float = Field(ge=0, le=100)
    total_gb: float = Field(default=0, ge=0)
    used_kb: int = Field(default=0, ge=0)
    available_kb: int = Field(default=0, ge=0)


class UptimeBlock(BaseModel):
    model_config = ConfigDict(extra="forbid")

    seconds: int = Field(default=0, ge=0)
    human: str = "0m"


class LoadBlock(BaseModel):
    model_config = ConfigDict(extra="forbid")

    one: float = Field(default=0, ge=0)
    five: float = Field(default=0, ge=0)
    fifteen: float = Field(default=0, ge=0)


class ProcessEntry(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pid: int = Field(default=0, ge=0)
    name: str = "unknown"
    cpu_percent: float = Field(default=0, ge=0)
    mem_percent: float = Field(default=0, ge=0)


class MetricIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    hostname: str = Field(default="unknown", max_length=255)
    timestamp: Optional[str] = None
    cpu: CPUBlock
    memory: MemoryBlock
    disk: DiskBlock
    uptime: UptimeBlock = UptimeBlock()
    load_average: LoadBlock = LoadBlock()
    top_processes: List[ProcessEntry] = Field(default_factory=list, max_length=50)
    services: Dict[str, str] = Field(default_factory=dict, max_length=50)

    @field_validator("hostname")
    @classmethod
    def hostname_not_blank(cls, v: str) -> str:
        return (v or "unknown").strip()[:255] or "unknown"


class AlertOut(BaseModel):
    id: int
    metric: str
    value: float
    threshold: float
    message: str
    severity: str
    created_at: str
    hostname: str = "unknown"


# ---------------------------------------------------------------------------
# Alert evaluation
# ---------------------------------------------------------------------------
# metric key -> (label, threshold attribute, severity)
THRESHOLD_MAP = {
    "cpu": ("CPU", "CPU_THRESHOLD", "critical"),
    "ram": ("RAM", "RAM_THRESHOLD", "critical"),
    "disk": ("Disk", "DISK_THRESHOLD", "warning"),
}

# Identifies which raw field a metric key reads; also reused by unit tests.
FIELD_MAP = {"cpu": "cpu_percent", "ram": "ram_percent", "disk": "disk_percent"}


def _recent_alert_exists(
    conn: sqlite3.Connection, metric: str, hostname: str, since_iso: str
) -> bool:
    """
    True when the same (metric, host) pair already alerted inside the cooldown
    window. Scoping by hostname keeps one noisy host from muting alerts for
    every other host reporting into the same database.
    """
    row = conn.execute(
        "SELECT 1 FROM alerts WHERE metric = ? AND hostname = ? AND created_at >= ? LIMIT 1",
        (metric, hostname, since_iso),
    ).fetchone()
    return row is not None


def _latest_host_state(conn: sqlite3.Connection, hostname: str) -> Optional[str]:
    """Return the latest host status alert metric ('host_down'/'host_recovered')."""
    row = conn.execute(
        """SELECT metric FROM alerts
           WHERE hostname = ? AND metric IN ('host_down', 'host_recovered')
           ORDER BY created_at DESC, id DESC LIMIT 1""",
        (hostname,),
    ).fetchone()
    return row["metric"] if row else None


def maybe_create_recovery_alert(
    conn: sqlite3.Connection, hostname: str
) -> Optional[Dict[str, Any]]:
    """
    If the host currently has an unresolved host_down alert, record one
    host_recovered alert. The caller commits the transaction.
    """
    if _latest_host_state(conn, hostname) != "host_down":
        return None

    message = f"Host {hostname} recovered and is reporting again"
    created_at = iso()
    cursor = conn.execute(
        """INSERT INTO alerts (metric_id, hostname, metric, value, threshold, message, severity, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            None, hostname, "host_recovered", 0.0, float(settings.HOST_DOWN_SECONDS),
            message, "info", created_at,
        ),
    )
    return {
        "id": cursor.lastrowid,
        "metric": "host_recovered",
        "value": 0.0,
        "threshold": float(settings.HOST_DOWN_SECONDS),
        "message": message,
        "severity": "info",
        "hostname": hostname,
        "created_at": created_at,
    }


def check_host_down(conn: sqlite3.Connection) -> List[Dict[str, Any]]:
    """
    Create one host_down alert per outage for each real host whose latest
    non-simulated sample is older than HOST_DOWN_SECONDS. Repeated checks,
    cooldowns, and acknowledgements never create a second alert until the host
    reports again (which records host_recovered). Returns created alerts; the
    caller commits the transaction.
    """
    if settings.HOST_DOWN_SECONDS <= 0:
        return []

    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")

    now = utcnow()
    stale_before = iso(now - timedelta(seconds=settings.HOST_DOWN_SECONDS))
    rows = conn.execute(
        """SELECT hostname, MAX(collected_at) AS last_seen
           FROM metrics
           WHERE simulated = 0
           GROUP BY hostname
           HAVING MAX(collected_at) < ?""",
        (stale_before,),
    ).fetchall()

    created: List[Dict[str, Any]] = []
    for row in rows:
        hostname = row["hostname"]
        # One alert per outage: only fire when the latest state is not already down.
        if _latest_host_state(conn, hostname) == "host_down":
            continue

        last_seen = row["last_seen"]
        message = (
            f"Host {hostname} has not reported for more than "
            f"{settings.HOST_DOWN_SECONDS}s (last seen {last_seen})"
        )
        created_at = iso(now)
        cursor = conn.execute(
            """INSERT INTO alerts (metric_id, hostname, metric, value, threshold, message, severity, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                None, hostname, "host_down", float(settings.HOST_DOWN_SECONDS),
                float(settings.HOST_DOWN_SECONDS), message, "critical", created_at,
            ),
        )
        created.append(
            {
                "id": cursor.lastrowid,
                "metric": "host_down",
                "value": float(settings.HOST_DOWN_SECONDS),
                "threshold": float(settings.HOST_DOWN_SECONDS),
                "message": message,
                "severity": "critical",
                "hostname": hostname,
                "created_at": created_at,
            }
        )
    return created


def evaluate_alerts(
    conn: sqlite3.Connection, metric_id: int, snap: MetricIn, cpu: float, ram: float, disk: float
) -> List[Dict[str, Any]]:
    """
    Compare a snapshot against the configured thresholds and persist one alert
    row per breached metric (subject to the cooldown window).
    Returns the list of newly created alerts; the caller commits the transaction.
    """
    # Ingestion's metric INSERT already holds the write lock. Otherwise, take
    # it before reading the cooldown so another writer cannot race the insert.
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")

    values = {"cpu": cpu, "ram": ram, "disk": disk}
    cooldown_since = iso(utcnow() - timedelta(seconds=settings.ALERT_COOLDOWN_SECONDS))
    created: List[Dict[str, Any]] = []

    for key, (label, attr, severity) in THRESHOLD_MAP.items():
        threshold = float(getattr(settings, attr))
        value = float(values[key])
        if value <= threshold:
            continue
        if settings.ALERT_COOLDOWN_SECONDS > 0 and _recent_alert_exists(
            conn, key, snap.hostname, cooldown_since
        ):
            log.debug("Alert for %s on %s suppressed by cooldown window", key, snap.hostname)
            continue

        message = f"{label} usage {value:.2f}% exceeded threshold {threshold:g}%"
        cursor = conn.execute(
            """INSERT INTO alerts (metric_id, hostname, metric, value, threshold, message, severity, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (metric_id, snap.hostname, key, round(value, 2), threshold, message, severity, iso()),
        )
        created.append(
            {
                "id": cursor.lastrowid,
                "metric": key,
                "value": round(value, 2),
                "threshold": threshold,
                "message": message,
                "severity": severity,
                "hostname": snap.hostname,
                "created_at": iso(),
            }
        )

    return created


def _mark_alerts_notified(alert_ids: List[int]) -> None:
    with closing(get_db()) as conn:
        conn.executemany(
            "UPDATE alerts SET notified = 1 WHERE id = ?",
            [(alert_id,) for alert_id in alert_ids],
        )
        conn.commit()


async def notify_telegram(
    alerts: List[Dict[str, Any]], snap: Optional[MetricIn] = None
) -> None:
    """
    Send one consolidated Telegram message per request. Alerts without a metric
    snapshot (host_down / host_recovered) are supported: the snapshot footer is
    omitted and hosts are taken from the alert rows. Never raises: a failed
    notification must not fail metric ingestion.
    """
    if not alerts or not settings.telegram_enabled:
        return

    if snap is not None:
        hosts = [snap.hostname]
    else:
        hosts = list(dict.fromkeys(str(a.get("hostname", "unknown")) for a in alerts))

    lines = [
        "🚨 <b>Server health alert</b>",
        f"<b>Host:</b> {html.escape(', '.join(hosts))}",
        "",
    ]
    for a in alerts:
        severity = a["severity"]
        if severity == "critical":
            icon = "🔴"
        elif severity == "info":
            icon = "🟢"
        else:
            icon = "🟠"
        lines.append(f"{icon} {html.escape(str(a['message']))}")
    if snap is not None:
        lines += [
            "",
            f"CPU {snap.cpu.usage_percent:.1f}% · RAM {snap.memory.usage_percent:.1f}% · Disk {snap.disk.usage_percent:.1f}%",
        ]
    text = "\n".join(lines)

    url = f"https://api.telegram.org/bot{settings.TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        async with httpx.AsyncClient(timeout=settings.TELEGRAM_TIMEOUT) as client:
            resp = await client.post(
                url,
                json={
                    "chat_id": settings.TELEGRAM_CHAT_ID,
                    "text": text,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                },
            )
        if resp.status_code == 200 and resp.json().get("ok"):
            log.info("Telegram alert delivered (%d alert(s))", len(alerts))
            await asyncio.to_thread(
                _mark_alerts_notified, [a["id"] for a in alerts]
            )
        else:
            # Telegram returns useful JSON errors (bad token, chat not found...)
            log.warning("Telegram rejected alert: HTTP %s %s", resp.status_code, resp.text[:300])
    except httpx.TimeoutException:
        log.warning("Telegram notification timed out after %.1fs", settings.TELEGRAM_TIMEOUT)
    except Exception as exc:  # noqa: BLE001 - notification is best-effort
        log.warning("Telegram notification failed: %s", exc)


# ---------------------------------------------------------------------------
# Row serialisation
# ---------------------------------------------------------------------------
def _safe_json(raw: Any, default: Any) -> Any:
    """Decode a JSON text column defensively (legacy rows may be malformed)."""
    if raw in (None, "", b""):
        return default
    if isinstance(raw, (list, dict)):
        return raw
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return default


def row_to_metric(row: sqlite3.Row) -> Dict[str, Any]:
    """Expand a flat metrics row into the nested shape the dashboard consumes."""
    return {
        "id": row["id"],
        "hostname": row["hostname"],
        "timestamp": row["collected_at"],
        "cpu": {"usage_percent": row["cpu_percent"], "cores": row["cpu_cores"]},
        "memory": {
            "used_mb": row["ram_used_mb"],
            "total_mb": row["ram_total_mb"],
            "usage_percent": row["ram_percent"],
        },
        "disk": {"usage_percent": row["disk_percent"]},
        "uptime": {"seconds": row["uptime_seconds"], "human": row["uptime_human"]},
        "load_average": {"one": row["load_1"], "five": row["load_5"], "fifteen": row["load_15"]},
        "top_processes": _safe_json(row["top_processes"], []),
        "services": _safe_json(row["services"], {}),
    }


def row_to_alert(row: sqlite3.Row) -> Dict[str, Any]:
    return {
        "id": row["id"],
        "metric": row["metric"],
        "hostname": row["hostname"],
        "value": row["value"],
        "threshold": row["threshold"],
        "message": row["message"],
        "severity": row["severity"],
        "acknowledged": bool(row["acknowledged"]),
        "created_at": row["created_at"],
    }


# ---------------------------------------------------------------------------
# App lifespan
# ---------------------------------------------------------------------------
def _run_monitor_cycle() -> List[Dict[str, Any]]:
    """Blocking DB half of one background monitor cycle (run off the event loop)."""
    with closing(get_db()) as conn:
        # Prune first so hosts whose samples are past retention do not raise
        # fresh host_down alerts.
        prune_old_data(conn)
        alerts = check_host_down(conn)
        conn.commit()
    return alerts


async def monitor_cycle() -> List[Dict[str, Any]]:
    """Check host liveness and prune old rows, then notify for new host alerts."""
    alerts = await asyncio.to_thread(_run_monitor_cycle)
    if alerts:
        log.warning(
            "Host status change(s): %s",
            ", ".join(a["message"] for a in alerts),
        )
        await notify_telegram(alerts)
    return alerts


async def monitor_loop(interval: Optional[float] = None) -> None:
    """Periodic background task; a failure in one cycle is logged and retried."""
    delay = settings.MONITOR_INTERVAL_SECONDS if interval is None else interval
    while True:
        await asyncio.sleep(delay)
        try:
            await monitor_cycle()
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - keep the monitor alive
            log.exception("Health monitor cycle failed; retrying in %.1fs", delay)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    prune_old_data()
    monitor_task = asyncio.create_task(monitor_loop(), name="health-monitor-loop")
    app.state.monitor_task = monitor_task
    if settings.telegram_enabled:
        log.info("Telegram notifications enabled")
    else:
        log.info("Telegram notifications disabled (no token/chat id configured)")
    log.info(
        "Thresholds -> CPU %g%% | RAM %g%% | Disk %g%%",
        settings.CPU_THRESHOLD, settings.RAM_THRESHOLD, settings.DISK_THRESHOLD,
    )
    try:
        yield
    finally:
        monitor_task.cancel()
        with suppress(asyncio.CancelledError):
            await monitor_task
        log.info("Background health monitor stopped")


app = FastAPI(
    title="Linux Server Health Monitor",
    version="1.0.0",
    description="Collects Linux metrics via a bash agent and exposes an alerting dashboard API.",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[settings.CORS_ORIGIN],
    allow_methods=["GET", "POST"],
    allow_headers=["Content-Type", "X-API-Key"],
)


@app.exception_handler(sqlite3.Error)
async def sqlite_error_handler(request: Request, exc: sqlite3.Error):
    """Turn database failures into a clean 503 instead of a 500 traceback."""
    log.error("Database error on %s: %s", request.url.path, exc)
    return JSONResponse(
        status_code=503,
        content={"detail": "Database unavailable"},
    )


async def require_api_key(api_key: Optional[str] = Header(default=None, alias="X-API-Key")) -> None:
    if settings.API_KEY and not compare_digest((api_key or "").encode(), settings.API_KEY.encode()):
        raise HTTPException(status_code=401, detail="Missing or invalid API key")


# ---------------------------------------------------------------------------
# API: ingest
# ---------------------------------------------------------------------------
@app.post("/api/metrics", status_code=201, dependencies=[Depends(require_api_key)])
async def create_metric(payload: MetricIn) -> Dict[str, Any]:
    """
    Store one validated snapshot, evaluate thresholds, record recovery when a
    previously-down host reports again, and notify if anything was created.
    """
    cpu = float(payload.cpu.usage_percent)
    ram = float(payload.memory.usage_percent)
    disk = float(payload.disk.usage_percent)
    collected_at = payload.timestamp or iso()
    now = utcnow()
    # Normalise arbitrary client timestamps into our canonical format, clamp
    # far-future values (clock skew / bad clients) to server time, and reject
    # samples past the retention window before storing or alerting.
    try:
        parsed = datetime.fromisoformat(collected_at.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        if parsed > now + timedelta(minutes=5):
            parsed = now
        if settings.RETENTION_DAYS > 0 and parsed < now - timedelta(days=settings.RETENTION_DAYS):
            raise HTTPException(
                status_code=422,
                detail=(
                    "Timestamp is older than the retention window "
                    f"({settings.RETENTION_DAYS} days)"
                ),
            )
        collected_at = iso(parsed)
    except (ValueError, AttributeError):
        collected_at = iso(now)

    top = [p.model_dump() for p in payload.top_processes][:10]
    services = {str(k): str(v) for k, v in payload.services.items()} if payload.services else {}

    with closing(get_db()) as conn:
        cursor = conn.execute(
            """INSERT INTO metrics (
                   hostname, collected_at, cpu_percent, cpu_cores, ram_percent, ram_used_mb,
                   ram_total_mb, disk_percent, load_1, load_5, load_15, uptime_seconds,
                   uptime_human, top_processes, services, created_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                payload.hostname, collected_at, cpu, int(payload.cpu.cores), ram,
                int(payload.memory.used_mb), int(payload.memory.total_mb), disk,
                float(payload.load_average.one), float(payload.load_average.five),
                float(payload.load_average.fifteen), int(payload.uptime.seconds),
                str(payload.uptime.human), json.dumps(top), json.dumps(services), iso(),
            ),
        )
        metric_id = cursor.lastrowid
        new_alerts = evaluate_alerts(conn, metric_id, payload, cpu, ram, disk)
        recovery = maybe_create_recovery_alert(conn, payload.hostname)
        if recovery is not None:
            new_alerts.append(recovery)
        conn.commit()

    if new_alerts:
        log.warning(
            "Alert(s) on %s: %s",
            payload.hostname, ", ".join(a["message"] for a in new_alerts),
        )
        await notify_telegram(new_alerts, payload)

    return {
        "status": "ok",
        "id": metric_id,
        "alerts_created": len(new_alerts),
        "alerts": new_alerts,
    }


# ---------------------------------------------------------------------------
# API: read
# ---------------------------------------------------------------------------
@app.get("/api/metrics/latest")
async def latest_metric() -> Dict[str, Any]:
    """Most recent snapshot + active alerts (last 24h, newest first)."""
    with closing(get_db()) as conn:
        row = conn.execute(
            "SELECT * FROM metrics ORDER BY collected_at DESC, id DESC LIMIT 1"
        ).fetchone()
        since = iso(utcnow() - timedelta(hours=24))
        alert_rows = conn.execute(
            "SELECT * FROM alerts WHERE created_at >= ? ORDER BY created_at DESC LIMIT 20",
            (since,),
        ).fetchall()
        counts = conn.execute(
            """SELECT COUNT(*) AS total,
                      COALESCE(SUM(CASE WHEN severity = 'critical' THEN 1 ELSE 0 END), 0) AS critical
               FROM alerts WHERE created_at >= ?""",
            (since,),
        ).fetchone()

    alerts = [row_to_alert(r) for r in alert_rows]
    if row is None:
        # First boot / empty DB: a well-defined shape beats a 404 for the UI.
        return {
            "status": "empty",
            "message": "No metrics collected yet. Start the collector or press 'Simulate Load Spike'.",
            "metric": None,
            "alerts": [],
            "alert_summary": {"total": 0, "critical": 0},
            "thresholds": settings.thresholds,
        }

    return {
        "status": "ok",
        "metric": row_to_metric(row),
        "alerts": alerts,
        "alert_summary": {"total": counts["total"], "critical": counts["critical"]},
        "thresholds": settings.thresholds,
    }


HISTORY_FIELDS = ("id", "timestamp", "cpu", "ram", "disk", "load_1")
EXPORT_FIELDS = (*HISTORY_FIELDS, "hostname")


def recent_metrics(
    limit: int, hostname: Optional[str] = None
) -> tuple[int, list[sqlite3.Row]]:
    """Fetch the newest bounded window and return it in chronological order."""
    limit = max(1, min(limit, settings.HISTORY_LIMIT_MAX))
    query = """SELECT id, collected_at AS timestamp, cpu_percent AS cpu,
                      ram_percent AS ram, disk_percent AS disk, load_1, hostname
               FROM metrics"""
    params: list[Any] = []
    if hostname is not None:
        query += " WHERE hostname = ?"
        params.append(hostname)
    query += " ORDER BY collected_at DESC, id DESC LIMIT ?"
    params.append(limit)
    with closing(get_db()) as conn:
        rows = conn.execute(query, params).fetchall()
    rows.reverse()
    return limit, rows


@app.get("/api/metrics/history")
def metrics_history(limit: int = 30, hostname: Optional[str] = None) -> Dict[str, Any]:
    """Return the recent time series for charting, oldest to newest."""
    limit, rows = recent_metrics(limit, hostname=hostname)
    points = [{field: row[field] for field in HISTORY_FIELDS} for row in rows]
    return {"status": "ok", "count": len(points), "limit": limit, "data": points}


def _csv_hostname(hostname: str) -> str:
    # Spreadsheet apps can evaluate cells as formulas even when CSV-quoted.
    if hostname.startswith(("\t", "\r", "\n")) or hostname.lstrip().startswith(
        ("=", "+", "-", "@", "＝", "＋", "－", "＠")
    ):
        return "'" + hostname
    return hostname


@app.get(
    "/api/metrics/export",
    responses={200: {"content": {"text/csv": {"schema": {"type": "string"}}}}},
)
def export_metrics(format: Literal["csv", "json"] = "csv", limit: int = 100) -> Response:
    """Download a bounded window of recent metric samples, oldest to newest."""
    limit, rows = recent_metrics(limit)
    headers = {
        "Content-Disposition": f'attachment; filename="metrics.{format}"',
        "Cache-Control": "no-store",
    }
    if format == "json":
        return JSONResponse(
            {"status": "ok", "count": len(rows), "limit": limit, "data": [dict(row) for row in rows]},
            headers=headers,
        )

    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=EXPORT_FIELDS, quoting=csv.QUOTE_ALL)
    writer.writeheader()
    for row in rows:
        writer.writerow({**dict(row), "hostname": _csv_hostname(row["hostname"])})
    return Response(output.getvalue(), media_type="text/csv", headers=headers)


@app.get("/api/alerts")
async def list_alerts(limit: int = 50, hours: int = 24) -> Dict[str, Any]:
    """Alert log query used by the dashboard's alerts panel."""
    limit = max(1, min(int(limit), 500))
    hours = max(1, min(int(hours), 24 * 30))
    since = iso(utcnow() - timedelta(hours=hours))
    with closing(get_db()) as conn:
        rows = conn.execute(
            "SELECT * FROM alerts WHERE created_at >= ? ORDER BY created_at DESC LIMIT ?",
            (since, limit),
        ).fetchall()
    return {"status": "ok", "count": len(rows), "data": [row_to_alert(r) for r in rows]}


@app.post("/api/alerts/{alert_id}/ack", dependencies=[Depends(require_api_key)])
async def acknowledge_alert(alert_id: int) -> Dict[str, Any]:
    """Mark an alert as acknowledged."""
    with closing(get_db()) as conn:
        cursor = conn.execute(
            "UPDATE alerts SET acknowledged = 1 WHERE id = ?", (alert_id,)
        )
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Alert not found")
        conn.commit()
        row = conn.execute("SELECT * FROM alerts WHERE id = ?", (alert_id,)).fetchone()
    return {
        "status": "ok",
        "id": alert_id,
        "acknowledged": True,
        "alert": row_to_alert(row),
    }


# ---------------------------------------------------------------------------
# API: helpers for demos/testing
# ---------------------------------------------------------------------------
def _spike_processes() -> List[Dict[str, Any]]:
    """Plausible offenders so the dashboard table looks realistic during a demo."""
    return [
        {"pid": 2317, "name": "ffmpeg", "cpu_percent": 68.4, "mem_percent": 12.6},
        {"pid": 4412, "name": "node", "cpu_percent": 41.2, "mem_percent": 22.8},
        {"pid": 1908, "name": "mysqld", "cpu_percent": 27.9, "mem_percent": 34.1},
        {"pid": 5520, "name": "python3", "cpu_percent": 18.3, "mem_percent": 9.4},
        {"pid": 6121, "name": "jetty", "cpu_percent": 11.7, "mem_percent": 15.2},
    ]


@app.post("/api/simulate-spike", status_code=201, dependencies=[Depends(require_api_key)])
async def simulate_spike() -> Dict[str, Any]:
    """
    Inject a synthetic high-CPU/high-RAM/high-disk snapshot so alerting can be
    verified end-to-end without stressing the host. A threshold of 100% cannot
    be breached, so it won't produce a simulated alert.
    """
    def spike_value(threshold: float, low: float, high: float) -> float:
        return round(min(100, max(threshold + 1, random.uniform(low, high))), 2)

    cpu = spike_value(settings.CPU_THRESHOLD, 82, 99.4)
    ram = spike_value(settings.RAM_THRESHOLD, 86, 98.9)
    disk = spike_value(settings.DISK_THRESHOLD, 91, 97.5)

    with closing(get_db()) as conn:
        host_row = conn.execute(
            """SELECT hostname, ram_total_mb, uptime_seconds FROM metrics
               WHERE hostname NOT LIKE '%-spike' ORDER BY id DESC LIMIT 1"""
        ).fetchone()
        hostname = (host_row["hostname"] if host_row else "simulated-host") + "-spike"
        total_mb = int(host_row["ram_total_mb"]) if host_row and host_row["ram_total_mb"] else 16384
        uptime = int(host_row["uptime_seconds"]) if host_row else 86400 * 3

        snap = MetricIn(
            hostname=hostname,
            timestamp=iso(),
            cpu=CPUBlock(usage_percent=cpu, cores=os.cpu_count() or 1),
            memory=MemoryBlock(
                total_mb=total_mb,
                used_mb=int(total_mb * ram / 100),
                usage_percent=ram,
            ),
            disk=DiskBlock(mount="/", usage_percent=disk, total_gb=120.0),
            uptime=UptimeBlock(seconds=uptime, human="3d 0h 0m"),
            load_average=LoadBlock(
                one=round(cpu / 100 * (os.cpu_count() or 2) * 1.4, 2),
                five=round(cpu / 100 * (os.cpu_count() or 2) * 1.1, 2),
                fifteen=round(cpu / 100 * (os.cpu_count() or 2) * 0.8, 2),
            ),
            top_processes=[ProcessEntry(**p) for p in _spike_processes()],
            services={
                "cron": "active",
                "ssh": "active",
                "docker": random.choice(["active", "inactive"]),
            },
        )

        cursor = conn.execute(
            """INSERT INTO metrics (
                   hostname, collected_at, cpu_percent, cpu_cores, ram_percent, ram_used_mb,
                   ram_total_mb, disk_percent, load_1, load_5, load_15, uptime_seconds,
                   uptime_human, top_processes, services, simulated, created_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                snap.hostname, snap.timestamp, cpu, int(snap.cpu.cores), ram,
                snap.memory.used_mb, total_mb, disk,
                snap.load_average.one, snap.load_average.five, snap.load_average.fifteen,
                uptime, snap.uptime.human,
                json.dumps([p.model_dump() for p in snap.top_processes]),
                json.dumps(snap.services), 1, iso(),
            ),
        )
        metric_id = cursor.lastrowid
        # Bypass the cooldown for an explicit demo action.
        new_alerts: List[Dict[str, Any]] = []
        for key, (label, attr, severity) in THRESHOLD_MAP.items():
            value = {"cpu": cpu, "ram": ram, "disk": disk}[key]
            threshold = float(getattr(settings, attr))
            if value <= threshold:
                continue
            message = f"{label} usage {value:.2f}% exceeded threshold {threshold:g}% (simulated)"
            cur = conn.execute(
                """INSERT INTO alerts (metric_id, hostname, metric, value, threshold, message, severity, created_at)
                   VALUES (?,?,?,?,?,?,?,?)""",
                (metric_id, snap.hostname, key, round(value, 2), threshold, message, severity, iso()),
            )
            new_alerts.append(
                {
                    "id": cur.lastrowid, "metric": key, "value": round(value, 2),
                    "threshold": threshold, "message": message, "severity": severity,
                    "hostname": snap.hostname, "created_at": iso(),
                }
            )
        conn.commit()

    log.warning("Simulated spike injected: CPU %.1f%% RAM %.1f%% Disk %.1f%%", cpu, ram, disk)
    await notify_telegram(new_alerts, snap)

    return {
        "status": "ok",
        "id": metric_id,
        "simulated": {"cpu": cpu, "ram": ram, "disk": disk, "hostname": snap.hostname},
        "alerts_created": len(new_alerts),
        "alerts": new_alerts,
    }


@app.get("/api/health")
async def health() -> Dict[str, Any]:
    """Liveness/readiness probe used by Docker healthchecks and cron monitors."""
    try:
        with closing(get_db()) as conn:
            total = conn.execute("SELECT COUNT(*) AS c FROM metrics").fetchone()["c"]
            alerts = conn.execute("SELECT COUNT(*) AS c FROM alerts").fetchone()["c"]
        return {
            "status": "ok",
            "metrics_stored": total,
            "alerts_stored": alerts,
            "telegram_enabled": settings.telegram_enabled,
            "time": iso(),
        }
    except sqlite3.Error as exc:
        log.error("Database error on /api/health: %s", exc)
        return JSONResponse(
            status_code=503,
            content={"status": "error", "detail": "Database unavailable"},
        )


# ---------------------------------------------------------------------------
# Dashboard
# ---------------------------------------------------------------------------
@app.get("/", include_in_schema=False)
async def dashboard():
    """Serve the single-page UI, or a helpful message if it is missing."""
    index = FRONTEND_DIR / "index.html"
    if index.is_file():
        return FileResponse(index, media_type="text/html")
    return JSONResponse(
        status_code=500,
        content={
            "detail": "frontend/index.html not found",
            "expected_path": str(index),
            "hint": "Keep the frontend/ directory next to backend/ in the project root.",
        },
    )


@app.get("/favicon.ico", include_in_schema=False)
async def favicon():
    """Avoid noisy 404s in the browser console."""
    return JSONResponse(status_code=204, content=None)


if __name__ == "__main__":  # pragma: no cover - convenience entrypoint
    import uvicorn

    uvicorn.run(
        "backend.app:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8000")),
        reload=os.getenv("RELOAD", "0") == "1",
    )
