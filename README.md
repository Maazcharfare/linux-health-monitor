# Linux Server Health Monitor & Alert Dashboard

A lightweight, dependency-light monitoring stack for Linux servers: a **bash
collector** scrapes real system metrics, a **FastAPI + SQLite** backend stores
them and evaluates alert thresholds, and a **single-page dashboard** renders
everything live with zero build step.

Built to survive real-world conditions: missing services, absent binaries,
containers without systemd, unreachable APIs, and an empty database on first boot.

![Dashboard preview](docs/dashboard.png)

---

## Table of contents

- [Architecture](#architecture)
- [Feature overview](#feature-overview)
- [Project structure](#project-structure)
- [Quick start (local)](#quick-start-local)
- [Configuration](#configuration)
- [Running the collector on a schedule](#running-the-collector-on-a-schedule)
- [Docker deployment](#docker-deployment)
- [API reference](#api-reference)
- [Alerting & notifications](#alerting--notifications)
- [Edge cases handled](#edge-cases-handled)
- [Testing](#testing)
- [Dashboard preview](#dashboard-preview)
- [Troubleshooting](#troubleshooting)
- [Security notes](#security-notes)

---

## Architecture

```
┌────────────────────────┐        HTTP POST (JSON)        ┌──────────────────────────┐
│  collector/            │  ───────────────────────────▶  │  backend/app.py          │
│  collect_metrics.sh    │                                │  FastAPI + Pydantic      │
│                        │  ◀── curl -f, 5s timeout ───   │                          │
│  • /proc/stat, meminfo │                                │  POST /api/metrics       │
│  • df -P /             │        on failure:             │   ├─ validate payload    │
│  • ps -eo (top 5)      │  ──▶ collector/fallback_       │   ├─ INSERT metrics      │
│  • systemctl is-active │      metrics.json (buffered)   │   └─ evaluate thresholds │
└────────────────────────┘                                │        ├─ INSERT alerts │
          ▲                                               │        └─ Telegram (opt) │
          │ cron: every minute                            │                          │
          │                                               │  SQLite: metrics.db      │
┌─────────┴──────────────┐                                │   ├─ metrics             │
│  crond / systemd timer │                                │   └─ alerts              │
└────────────────────────┘                                └────────────┬─────────────┘
                                                                       │ GET JSON
                                                          ┌────────────▼─────────────┐
                                                          │ frontend/index.html      │
                                                          │ Tailwind + Chart.js      │
                                                          │ polls every 5s           │
                                                          └──────────────────────────┘
```

**Design decisions**

| Choice | Why |
| --- | --- |
| Bash collector, not an agent daemon | Runs anywhere bash exists, dies after each cycle, no resident process to leak. Cron owns scheduling. |
| `/proc` first, tools second | `top`, `free` and `ps` are often missing in slim containers. `/proc/stat` and `/proc/meminfo` are always there. |
| SQLite (WAL mode) | Single file, zero ops, survives restarts. WAL lets the dashboard read while the collector writes. |
| Thresholds evaluated server-side | A misbehaving client cannot suppress or fabricate alerts; one policy for every host. |
| No frontend build step | `index.html` is served directly by FastAPI — no Node, no bundler, no CI. |
| Alerts de-duplicated per host | A sustained high-CPU event writes one alert, not 1,440 a day. |

---

## Feature overview

**Collector** (`collector/collect_metrics.sh`)
- CPU usage % via a `/proc/stat` delta (falls back to `top`, then load average)
- RAM used/total in MB and usage % (via `/proc/meminfo`, `MemAvailable`-aware)
- Root filesystem usage % and capacity via `df -P /`
- Uptime (seconds + human form) and 1/5/15-minute load average
- Top 5 CPU-consuming processes (PID, name, CPU %, RAM %)
- Service state for `cron`, `ssh`, `docker` — reported as `active`, `inactive`,
  `failed`, `unknown`, or `not-installed`, never as an error. Unit existence is
  verified separately, because `systemctl is-active` answers `inactive` for
  services that were never installed.
- Always emits **valid JSON**; all numbers sanitised, empty values defaulted
- Buffers the payload to `collector/fallback_metrics.json` if the API is down,
  exiting non-zero so cron/monitoring notices
- `--dry-run` prints the JSON without sending; `--verbose` explains what it did

**Backend** (`backend/app.py`)
- Auto-creates `metrics` + `alerts` tables and indexes on startup, and
  additively migrates older databases
- Strict Pydantic validation (percentages clamped to 0–100, `used > total`
  corrected, malformed timestamps normalised)
- Threshold evaluation with a per-host cooldown window to stop alert storms
- Optional Telegram notifications, sent asynchronously and never blocking ingest
- Graceful empty-database responses instead of 404s or 500s
- SQLite errors surface as clean `503`s, not tracebacks

**Dashboard** (`frontend/index.html`)
- Five status cards (CPU, RAM, Disk, Uptime, Load) with green/amber/red states
- Chart.js trend line for CPU, RAM and Disk over the last 30 samples
- Top 5 processes table (stacks into cards on phones)
- Service health badges, including `failed` and `not-installed`
- Recent alerts panel with severity chips and relative timestamps
- 5-second auto-refresh toggle, manual refresh, and **Simulate Load Spike**
- Polling pauses automatically in background tabs

---

## Project structure

```
linux-health-monitor/
├── collector/
│   └── collect_metrics.sh        # bash agent: gather + POST JSON
├── backend/
│   ├── __init__.py
│   └── app.py                    # FastAPI app, SQLite, alerting, dashboard route
├── frontend/
│   └── index.html                # single-page dashboard (Tailwind + Chart.js CDN)
├── tests/
│   └── test_app.py               # 26 pytest tests (API + collector integration)
├── scripts/
│   └── seed_demo_data.py         # generate realistic history for demos
├── docs/
│   ├── dashboard.png             # desktop screenshot
│   └── dashboard-mobile.png      # mobile screenshot
├── requirements.txt
├── .env.example
├── Dockerfile
├── docker-compose.yml
└── README.md
```

Runtime artefacts (created automatically, safe to delete):
`metrics.db`, `metrics.db-wal`, `metrics.db-shm`, `collector/fallback_metrics.json`.

---

## Quick start (local)

Requires **Python 3.10+**, **bash**, and **curl**.

```bash
git clone <your-repo-url> linux-health-monitor
cd linux-health-monitor

# 1. Virtualenv + dependencies
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 2. Configuration (optional — sensible defaults apply without it)
cp .env.example .env

# 3. Start the API + dashboard
uvicorn backend.app:app --host 0.0.0.0 --port 8000 --reload
```

Open <http://localhost:8000>. The dashboard shows *"no data yet"* until a
snapshot arrives — that is expected on a fresh install.

```bash
# 4. Send your first real snapshot (new terminal)
cd linux-health-monitor
./collector/collect_metrics.sh

# Inspect the payload without sending it
./collector/collect_metrics.sh --dry-run

# 5. Or fill the dashboard with realistic demo history
python scripts/seed_demo_data.py --count 30 --host web-prod-01
```

Interactive API docs are at <http://localhost:8000/docs>.

---

## Configuration

All settings are environment variables (read from `.env` automatically via
`python-dotenv`). Copy `.env.example` → `.env` and edit.

### Backend

| Variable | Default | Description |
| --- | --- | --- |
| `DB_PATH` | `./metrics.db` | SQLite file. Use `/data/metrics.db` in Docker. |
| `CPU_THRESHOLD` | `80` | Alert when CPU exceeds this %. |
| `RAM_THRESHOLD` | `85` | Alert when RAM exceeds this %. |
| `DISK_THRESHOLD` | `90` | Alert when disk exceeds this %. |
| `ALERT_COOLDOWN_SECONDS` | `300` | Min gap between two alerts for the same metric **on the same host**. `0` disables de-duplication. |
| `TELEGRAM_BOT_TOKEN` | *(empty)* | Bot token from @BotFather. Leave blank to disable. |
| `TELEGRAM_CHAT_ID` | *(empty)* | Target chat/channel id. |
| `TELEGRAM_TIMEOUT` | `5` | Seconds to wait for the Telegram API. |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`. |
| `HISTORY_LIMIT_MAX` | `1000` | Upper bound for `?limit=` on the history endpoint. |

### Collector

| Variable | Default | Description |
| --- | --- | --- |
| `API_URL` | `http://127.0.0.1:8000/api/metrics` | Where to POST. |
| `CURL_TIMEOUT` | `5` | curl connect/max timeout in seconds. |
| `SERVICE_LIST` | `cron ssh docker` | Space-separated services to probe. |
| `CPU_SAMPLE_SECONDS` | `1` | Delta window between two `/proc/stat` reads. |
| `FALLBACK_FILE` | `collector/fallback_metrics.json` | Where to buffer on failure. |
| `HOSTNAME_OVERRIDE` | *(empty)* | Override the reported hostname (useful in containers). |

> Thresholds are *exclusive*: a CPU reading of exactly `80.0%` does not breach
> an `80` threshold. Alerts fire at `80.01%` and above.

---

## Running the collector on a schedule

Cron is the recommended scheduler — one line, no daemon.

```bash
# Make the script executable
chmod +x collector/collect_metrics.sh

# Edit the crontab for the user who should collect metrics
crontab -e
```

Add **one** of the following:

```cron
# Every minute, appending output to a log
* * * * * /opt/linux-health-monitor/collector/collect_metrics.sh >> /var/log/health-collector.log 2>&1

# Every minute, quiet on success (only failures are logged)
* * * * * /opt/linux-health-monitor/collector/collect_metrics.sh > /dev/null 2>> /var/log/health-collector.err

# Every minute with an explicit API URL (backend on another machine)
* * * * * API_URL=http://10.0.0.5:8000/api/metrics /opt/linux-health-monitor/collector/collect_metrics.sh > /dev/null 2>&1
```

Use absolute paths in crontab — `~` and relative paths resolve unpredictably
under cron. Verify the entry:

```bash
crontab -l
grep health-collector /var/log/syslog | tail   # confirm it fired
```

**systemd timer alternative** (better logging, `Persistent=true` catch-up):

```ini
# /etc/systemd/system/health-collector.service
[Unit]
Description=Linux health metric collector
After=network-online.target

[Service]
Type=oneshot
ExecStart=/opt/linux-health-monitor/collector/collect_metrics.sh
User=monitor
```

```ini
# /etc/systemd/system/health-collector.timer
[Unit]
Description=Run health collector every minute

[Timer]
OnBootSec=30s
OnUnitActiveSec=60s
AccuracySec=5s

[Install]
WantedBy=timers.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now health-collector.timer
systemctl list-timers health-collector.timer
```

---

## Docker deployment

```bash
# Build and start the API + dashboard
docker compose up -d --build

# Confirm health
docker compose ps
curl -s localhost:8000/api/health | python3 -m json.tool

# Logs
docker compose logs -f api
```

Open <http://localhost:8000>. SQLite is persisted on the host at `./data/metrics.db`
because the compose file mounts `./data` → `/data` and sets `DB_PATH=/data/metrics.db`.

Feed it data either from the host (recommended, sees the real host `/proc`):

```bash
API_URL=http://127.0.0.1:8000/api/metrics ./collector/collect_metrics.sh
```

…or run the optional agent container:

```bash
docker compose --profile collector up -d
```

> **Important:** a container's `/proc` describes *the container*, not the host.
> For true host metrics, run the collector on the host via cron, or give the
> collector container host PID visibility (uncomment `pid: host` in
> `docker-compose.yml`).

Plain Docker, without Compose:

```bash
docker build -t linux-health-monitor:latest .

docker run -d --name health-monitor \
  -p 8000:8000 \
  -v "$PWD/data:/data" \
  -e DB_PATH=/data/metrics.db \
  -e CPU_THRESHOLD=80 -e RAM_THRESHOLD=85 -e DISK_THRESHOLD=90 \
  -e TELEGRAM_BOT_TOKEN="" -e TELEGRAM_CHAT_ID="" \
  --restart unless-stopped \
  linux-health-monitor:latest
```

Pass Telegram secrets at runtime via an env file instead of baking them in:

```bash
docker run -d --name health-monitor -p 8000:8000 \
  -v "$PWD/data:/data" --env-file .env \
  linux-health-monitor:latest
```

---

## API reference

Base URL: `http://localhost:8000`

### `POST /api/metrics` → `201`

Accepts one snapshot. Every block is optional; Pydantic fills safe defaults.

```bash
curl -X POST http://localhost:8000/api/metrics \
  -H 'Content-Type: application/json' \
  -d '{
    "hostname": "web-prod-01",
    "timestamp": "2026-12-08T11:04:10Z",
    "cpu": { "usage_percent": 42.5, "cores": 8 },
    "memory": { "total_mb": 16384, "used_mb": 8192, "usage_percent": 50.0 },
    "disk": { "usage_percent": 61.2, "total_gb": 120 },
    "uptime": { "seconds": 864000, "human": "10d 0h 0m" },
    "load_average": { "one": 1.2, "five": 1.0, "fifteen": 0.8 },
    "top_processes": [
      { "pid": 1201, "name": "nginx", "cpu_percent": 34.2, "mem_percent": 4.1 }
    ],
    "services": { "cron": "active", "ssh": "active", "docker": "not-installed" }
  }'
```

Response:

```json
{
  "status": "ok",
  "id": 42,
  "alerts_created": 0,
  "alerts": []
}
```

Invalid input returns `422` with field-level details. Percentages above 100 are
rejected outright rather than silently clamped.

### `GET /api/metrics/latest` → `200`

Most recent snapshot plus alerts from the last 24 hours. On an empty database it
returns `{"status": "empty", "metric": null, ...}` — never a 404.

```json
{
  "status": "ok",
  "metric": {
    "id": 42,
    "hostname": "web-prod-01",
    "timestamp": "2026-12-08T11:04:10Z",
    "cpu": { "usage_percent": 42.5, "cores": 8 },
    "memory": { "used_mb": 8192, "total_mb": 16384, "usage_percent": 50.0 },
    "disk": { "usage_percent": 61.2 },
    "uptime": { "seconds": 864000, "human": "10d 0h 0m" },
    "load_average": { "one": 1.2, "five": 1.0, "fifteen": 0.8 },
    "top_processes": [ { "pid": 1201, "name": "nginx", "cpu_percent": 34.2, "mem_percent": 4.1 } ],
    "services": { "cron": "active", "ssh": "active", "docker": "not-installed" }
  },
  "alerts": [],
  "alert_summary": { "total": 0, "critical": 0 },
  "thresholds": { "cpu": 80.0, "ram": 85.0, "disk": 90.0 }
}
```

### `GET /api/metrics/history?limit=30` → `200`

Chronological (oldest → newest) series for charting. `limit` is clamped to
`1 .. HISTORY_LIMIT_MAX`.

```json
{
  "status": "ok",
  "count": 3,
  "limit": 30,
  "data": [
    { "id": 40, "timestamp": "2026-12-08T11:02:10Z", "cpu": 22.1, "ram": 48.3, "disk": 61.0, "load_1": 0.42 },
    { "id": 41, "timestamp": "2026-12-08T11:03:10Z", "cpu": 31.7, "ram": 49.1, "disk": 61.0, "load_1": 0.61 },
    { "id": 42, "timestamp": "2026-12-08T11:04:10Z", "cpu": 42.5, "ram": 50.0, "disk": 61.2, "load_1": 1.20 }
  ]
}
```

### `POST /api/simulate-spike` → `201`

Injects a synthetic snapshot above every threshold to exercise alerting on
demand. The cooldown is bypassed for this endpoint so the alert always appears.

```bash
curl -X POST http://localhost:8000/api/simulate-spike
```

```json
{
  "status": "ok",
  "id": 43,
  "simulated": { "cpu": 91.4, "ram": 93.2, "disk": 95.1, "hostname": "web-prod-01-spike" },
  "alerts_created": 3,
  "alerts": [
    { "id": 12, "metric": "cpu", "value": 91.4, "threshold": 80.0, "severity": "critical",
      "message": "CPU usage 91.4% exceeded threshold 80% (simulated)",
      "hostname": "web-prod-01-spike", "created_at": "2026-12-08T11:09:00Z" }
  ]
}
```

### Supporting endpoints

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/api/health` | DB file path, row counts, Telegram status, server time. Used by Docker healthcheck. |
| `GET` | `/api/alerts?limit=50&hours=24` | Alert log with time-window filtering. |
| `GET` | `/` | The dashboard. |
| `GET` | `/docs` | Swagger UI. |

---

## Alerting & notifications

Alerts are evaluated on every ingest:

| Metric | Threshold variable | Default | Severity |
| --- | --- | --- | --- |
| CPU | `CPU_THRESHOLD` | `80%` | `critical` |
| RAM | `RAM_THRESHOLD` | `85%` | `critical` |
| Disk | `DISK_THRESHOLD` | `90%` | `warning` |

Each breach writes a row to `alerts` with the observed value, the threshold, a
human-readable message, severity and hostname.

**De-duplication.** Once an alert is written for a metric on a host, further
alerts for that same metric+host are suppressed for `ALERT_COOLDOWN_SECONDS`
(default 5 minutes). Different hosts are tracked independently, so one noisy
machine cannot mute the rest. `POST /api/simulate-spike` bypasses the cooldown.

### Enabling Telegram

1. Message [@BotFather](https://t.me/BotFather), run `/newbot`, copy the token.
2. Send any message to your new bot (or add it to a group).
3. Fetch the chat id:

   ```bash
   curl -s "https://api.telegram.org/bot<YOUR_TOKEN>/getUpdates" | python3 -m json.tool
   # look for "chat": { "id": -1001234567890, ... }
   ```

4. Put both values in `.env`:

   ```dotenv
   TELEGRAM_BOT_TOKEN=123456789:AAExampleTokenFromBotFather
   TELEGRAM_CHAT_ID=-1001234567890
   ```

5. Restart the API. On startup the log confirms
   `Telegram notifications enabled`.

You will receive one consolidated message per ingest, for example:

```
🚨 Server health alert
Host: web-prod-01

🔴 CPU usage 91.4% exceeded threshold 80%
🟠 Disk usage 95.1% exceeded threshold 90%

CPU 91.4% · RAM 93.2% · Disk 95.1%
```

Notification failures (bad token, chat not found, network timeout, rate limit)
are logged as warnings and **never** fail metric ingestion. Rows that were
delivered successfully are marked `notified = 1`.

Test it end-to-end:

```bash
curl -X POST http://localhost:8000/api/simulate-spike
docker compose logs api | grep -i telegram   # or your uvicorn console
```

---

## Edge cases handled

| Situation | Behaviour |
| --- | --- |
| Empty database on first boot | `/api/metrics/latest` returns `status: "empty"`; UI shows friendly placeholders. |
| `systemctl` exists but systemd is not PID 1 | Falls back to unit-file presence, then `pgrep`; reports `unknown` rather than guessing. |
| Service genuinely absent | Reported as `not-installed`; never an error or a failed run. |
| `systemctl is-active` lies for missing units | `is-active` returns `inactive` (rc 4) for units that were never installed, so unit existence is checked via `systemctl cat`, `list-unit-files`, unit-file paths and `/etc/init.d` first. |
| `top`, `free`, or `ps` missing | Falls back to `/proc`; process list becomes an empty array. |
| No permission for some `/proc` entries | Values default to `0` rather than aborting. |
| API unreachable / timeout | Payload written to `fallback_metrics.json` (atomic rename), exit code `1`. |
| `curl` not installed | Fallback file written, warning logged. |
| `HTTP 4xx/5xx` from API | Treated as failure (`curl -f`), triggers the fallback path. |
| Ram used > total (container skew) | `used_mb` clamped to `total_mb`. |
| CPU/RAM/disk > 100% | Rejected with `422` and a field-level error. |
| Garbage `timestamp` | Normalised to current UTC; ingest still succeeds. |
| Hostname with quotes/`<script>` | Stored verbatim; HTML-escaped on render (no XSS). |
| Malformed JSON post | `422`, server keeps running. |
| Unknown/extra JSON fields | Ignored. |
| Null or missing sub-blocks | Defaults applied per block. |
| SQLite locked by the collector | `busy_timeout=10s` + WAL; writer waits instead of erroring. |
| Database error | Returned as `503` JSON, not a traceback. |
| Old database missing new columns | Additive `ALTER TABLE` migration on startup. |
| History `limit` abuse | Clamped to `HISTORY_LIMIT_MAX` (1000). |
| Background browser tab | Polling pauses; resumes and refreshes on focus. |
| CDN unavailable (offline) | Charts fail gracefully; cards/tables/alerts (plain DOM) still work. |

---

## Testing

```bash
pip install pytest
pytest -q                       # 26 tests, ~5s
pytest -q -v                    # verbose
pytest -q tests/test_app.py::test_cooldown_is_scoped_per_host
```

Coverage includes schema creation, valid/invalid ingest, empty-database
responses, nested payload round-trips, all three thresholds, threshold
boundaries, alert de-duplication and its per-host scoping, history ordering and
limit clamping, spike simulation, the dashboard route, and two collector
integration tests (valid JSON output, and fallback-file writing when the API is
down).

Tests use a temporary database per test — your real `metrics.db` is untouched.

---

## Dashboard preview

**Desktop** — warning states active (CPU 71.4% / RAM 76.9% amber, disk at 80%,
load 3.90 on 8 cores), a `FAILED` service badge, and alerts from a simulated spike:

![Desktop dashboard](docs/dashboard.png)

**Mobile** — cards stack, and the process table becomes per-process cards so
CPU/MEM never get clipped:

<img src="docs/dashboard-mobile.png" alt="Mobile dashboard" width="360" />

Colour states: **green** = below 85% of threshold, **amber** = within 15% of it,
**red** = at or above it.

---

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| Dashboard shows *"no data yet"* | Send a snapshot: `./collector/collect_metrics.sh`. |
| Collector prints *"API unreachable"* | Backend not running, or wrong `API_URL`. Check `curl -s localhost:8000/api/health`. |
| `curl: (7) Failed to connect` | Nothing listening on port 8000 — start uvicorn / the container. |
| `Permission denied` running the script | `chmod +x collector/collect_metrics.sh`. |
| Cron never fires | Use absolute paths; check `/var/log/syslog`; ensure the script is executable and the shebang line is intact. |
| All services show `inactive` | Expected inside containers (no systemd). Run the collector on the host for real service state. |
| `database is locked` | Ensure only the API writes the DB; WAL should handle it. Set `DB_PATH` to a local disk, not NFS. |
| No Telegram message | Token/chat id unset, or wrong chat id. Check logs for `Telegram rejected alert: ...`. |
| Charts blank but cards populate | CDN blocked — Chart.js could not load. Serve the dashboard with internet access or self-host Chart.js. |
| `ModuleNotFoundError: backend` | Run `uvicorn` from the project root, or set `PYTHONPATH`. |
| Port already in use | `uvicorn backend.app:app --port 8001`, then update `API_URL`. |

Inspect or reset the database directly:

```bash
sqlite3 metrics.db "SELECT COUNT(*) FROM metrics;"
sqlite3 metrics.db "SELECT metric, value, threshold, created_at FROM alerts ORDER BY id DESC LIMIT 5;"
sqlite3 metrics.db "DELETE FROM metrics WHERE collected_at < date('now','-7 day');"   # retention
```

---

## Security notes

This project is designed for a trusted network (localhost, LAN, or behind a VPN
or reverse proxy). Before exposing it publicly:

- **Add authentication.** There is none by default; `/api/simulate-spike` and
  the read endpoints are open. Put it behind nginx with basic auth, an OAuth
  proxy, or add FastAPI dependencies.
- **Restrict CORS.** `allow_origins=["*"]` is set for LAN convenience. Narrow it
  to your dashboard's origin in production.
- **Keep secrets out of images.** Pass `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID`
  as runtime environment variables or an `--env-file`, never in the Dockerfile
  or a committed `.env`.
- **Terminate TLS** at a reverse proxy if metrics leave the host.
- The Docker image runs as the unprivileged `monitor` user (UID 1000).
- The collector needs no root and no `sudo`; it only reads `/proc`, `df`, `ps`
  and service state.

### nginx reverse proxy example

```nginx
server {
    listen 80;
    server_name monitor.example.com;

    location / {
        auth_basic "Health Monitor";
        auth_basic_user_file /etc/nginx/.htpasswd;

        proxy_pass http://127.0.0.1:8000;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }
}
```

---

## License

MIT — use it, fork it, ship it.
