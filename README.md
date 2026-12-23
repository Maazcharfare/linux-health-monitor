# Linux Server Health Monitor

See how a Linux server is doing at a glance, get alerted when resources run high, and download recent history for reporting.

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?logo=fastapi&logoColor=white)
![SQLite](https://img.shields.io/badge/SQLite-003B57?logo=sqlite&logoColor=white)
![Bash](https://img.shields.io/badge/Bash-4EAA25?logo=gnubash&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![Chart.js](https://img.shields.io/badge/Chart.js-FF6384?logo=chartdotjs&logoColor=white)
[![CI](https://github.com/Maazcharfare/linux-health-monitor/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Maazcharfare/linux-health-monitor/actions/workflows/ci.yml)

## Screenshots

**Desktop** · Resource trends, recent alerts, and service health in one view.

![Desktop dashboard with resource gauges, trend chart, and alert log](docs/dashboard.png)

**Mobile** · Stacked cards keep metrics and process details readable on a phone.

<img src="docs/dashboard-mobile.png" alt="Mobile dashboard with stacked system metrics, trend chart, alerts, and process cards" width="360" />

## What It Does

- **Collects real host metrics.** A Bash script reads CPU, memory, root disk usage, load, uptime, top processes, and selected service states.
- **Shows live status and trends.** The responsive Chart.js dashboard refreshes every five seconds, with no frontend build step.
- **Alerts on configurable limits.** Set CPU, RAM, and disk thresholds in `.env`; the dashboard shows the active values. Per-host, per-metric cooldowns reduce duplicate alerts, and a background monitor records one `host_down` alert per outage plus a `host_recovered` alert when the host returns. Telegram delivery is optional and includes host status changes.
- **Exports recent history.** Download CSV from **Resource Trends**, or use the API for CSV or JSON.
- **Demos without stressing the host.** **Simulate Load Spike** sends a synthetic reading through the alerting path.

## Architecture Flow

```text
Linux host → Bash collector (systemd / cron) → FastAPI → SQLite
                                                 │        metrics + alerts
                                                 ├─→ Chart.js dashboard (polling)
                                                 └─→ Telegram (optional)
```

FastAPI validates each snapshot (unknown fields are rejected and `usage_percent` is required in `cpu`, `memory`, and `disk`), stores it, and evaluates thresholds. A background task periodically checks host liveness and prunes old rows; `GET /api/health` is read-only. SQLite uses WAL mode so the dashboard can read while the collector writes. If delivery fails, the collector saves only the latest failed payload locally; it does not replay missed samples.

## Quick Start

### Docker Compose

From the repository root, with Docker and Compose installed:

```bash
docker compose up -d --build
```

Open [localhost:8000](http://localhost:8000). Compose binds the API to loopback and persists SQLite in the `metrics-data` named volume. If upgrading an existing Compose install, set `METRICS_VOLUME=./data` in `.env` before starting to keep using the existing bind-mounted database.

Send the first snapshot from the Linux host with `./collector/collect_metrics.sh`. For a demo instead, `docker compose --profile collector up -d --build` also starts a collector container. Its view of the system can differ from the host's.

### Local Python

Requires Python 3.10+, Bash and `curl`. From the repository root:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env                  # optional; defaults work without it
python -m uvicorn backend.app:app --host 127.0.0.1 --port 8000
```

In a second terminal, run `./collector/collect_metrics.sh`, or activate `.venv` and run `python scripts/seed_demo_data.py --count 30` for synthetic history. The dashboard shows an empty state until the first snapshot arrives.

## Configuration

Edit [`.env.example`](.env.example)'s settings in your local `.env`, then restart Uvicorn or run `docker compose up -d` to apply changes. Exported variables take precedence.

| Setting | Default | Behavior |
| --- | --- | --- |
| `CPU_THRESHOLD`, `RAM_THRESHOLD`, `DISK_THRESHOLD` | `80`, `85`, `90` | Percentages from 0 to 100; decimals allowed. Alerts fire strictly above the limit. A value of `100` disables that rule; invalid values fall back to defaults. |
| `ALERT_COOLDOWN_SECONDS` | `300` | Suppresses repeat threshold alerts for the same host and metric. Set `0` to disable suppression. Does not apply to host-down/recovery alerts. |
| `HISTORY_LIMIT_MAX` | `1000` | Maximum number of rows returned by history and export. |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` | unset | Set both to enable Telegram delivery for threshold, host-down, and recovery alerts. `notified` is set only after Telegram accepts the message. Keep `.env` out of Git. |
| `TELEGRAM_TIMEOUT` | `5` | Seconds to wait for the Telegram API before giving up. |
| `RETENTION_DAYS` | `30` | Prune metrics and alerts older than this many days on startup and in the periodic background task. When greater than `0`, ingest rejects samples older than this window with HTTP `422` before storing or alerting. `0` disables pruning and the timestamp check. |
| `HOST_DOWN_SECONDS` | `180` | Background task raises a `host_down` alert once per outage when a real host has not reported within this window, regardless of cooldown or acknowledgement; a `host_recovered` alert is created and sent when it reports again. Simulated `-spike` demo hosts are excluded; real hostnames ending in `-spike` are monitored normally. `0` disables host-down alerts. |
| `MONITOR_INTERVAL_SECONDS` | `30` | How often the background host-down check and retention prune run. |
| `API_KEY` | unset | When set, write endpoints require the `X-API-Key` header. Leave blank for unauthenticated local use. |
| `CORS_ORIGIN` | `http://localhost:8000` | The single browser origin allowed to make cross-origin requests. |

## API Endpoints

Interactive reference: [localhost:8000/docs](http://localhost:8000/docs).

| Method | Endpoint | Purpose |
| --- | --- | --- |
| GET | `/` | Live dashboard |
| POST | `/api/metrics` | Ingest a validated Linux snapshot and evaluate alerts; rejects samples older than the retention window with `422` |
| GET | `/api/metrics/latest` | Latest snapshot, recent alerts, and active thresholds |
| GET | `/api/metrics/history?limit=30&hostname=web-01` | Recent chart samples, oldest to newest; optional `hostname` filter |
| GET | `/api/metrics/export?format=csv&limit=100` | Download recent samples with hostname; `format=json` returns the same fields as a JSON attachment |
| GET | `/api/alerts?limit=50&hours=24` | Alert log filtered by time window |
| POST | `/api/alerts/{id}/ack` | Mark an alert as acknowledged (requires `X-API-Key` when configured) |
| POST | `/api/simulate-spike` | Inject a synthetic sample and bypass alert cooldown |
| GET | `/api/health` | Read-only SQLite readiness and row counts |

Exports select the latest 100 rows by default, up to `HISTORY_LIMIT_MAX`, and return them oldest first. For example:

```bash
curl -fS 'http://localhost:8000/api/metrics/export?format=csv&limit=100' -o metrics.csv
```

## Production Scheduling

On a systemd-based Linux host, install the script and the included [service](deploy/collect-metrics.service) and [timer](deploy/collect-metrics.timer). The timer runs the collector as an unprivileged user every minute.

```bash
getent passwd monitor >/dev/null || sudo useradd --system --no-create-home monitor
sudo install -D -m 0755 collector/collect_metrics.sh /opt/linux-health-monitor/collector/collect_metrics.sh
sudo install -m 0644 deploy/collect-metrics.{service,timer} /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now collect-metrics.timer
systemctl list-timers collect-metrics.timer
journalctl -u collect-metrics.service -n 20
```

The collector defaults to the local API. To override `API_URL` or another collector setting, use `/etc/linux-health-monitor/collector.env` (`KEY=value` lines). Failed deliveries save the latest payload in `/var/lib/linux-health-monitor/fallback_metrics.json`.

**Authentication and CORS:** Set `API_KEY` to require the `X-API-Key` header on write endpoints: `POST /api/metrics`, `POST /api/simulate-spike`, and `POST /api/alerts/{id}/ack`. When `API_KEY` is empty, those endpoints are unauthenticated. `GET` endpoints (including history, export, alerts, and health) remain public. `CORS_ORIGIN` allows cross-origin browser requests from exactly one origin (scheme, host, and port); it is not an authentication boundary. Keep the API on loopback or a trusted private network; use an authenticated TLS reverse proxy for remote access. Back up SQLite and configure `RETENTION_DAYS` for long-running instances.

## Running Tests

With the virtual environment activated:

```bash
python -m pip install -r requirements.txt pytest
bash -n collector/collect_metrics.sh
python -m pytest -q
```

Tests use throwaway SQLite databases. CI runs on pushes and pull requests targeting `main`, and also runs ShellCheck when installed.
