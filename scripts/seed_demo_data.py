#!/usr/bin/env python3
"""
Seed the health monitor with realistic-looking history.

Useful for demoing the dashboard, screenshots, and chart testing before you
have a day of real collector data.

    python scripts/seed_demo_data.py                       # 30 samples, 3 hosts
    python scripts/seed_demo_data.py --count 60 --interval 0
    python scripts/seed_demo_data.py --url http://server:8000 --spike

Samples are generated with smooth sine waves + noise (not random jumps) so the
resulting charts look like genuine server traffic. A final optional spike pushes
one sample over every threshold to exercise the alerting path.
"""

from __future__ import annotations

import argparse
import math
import random
import sys
import time
from datetime import datetime, timedelta, timezone

import httpx

PROCESS_POOL = [
    ("nginx", 1.2, 0.8),
    ("postgres", 6.4, 12.3),
    ("node", 14.7, 8.1),
    ("python3", 4.2, 5.6),
    ("redis-server", 2.1, 3.4),
    ("containerd", 1.8, 2.2),
    ("java", 22.5, 18.9),
    ("ffmpeg", 41.3, 9.7),
    ("mysqld", 12.8, 21.4),
    ("systemd-journald", 0.9, 1.1),
]


def build_snapshot(index: int, total: int, host: str, cores: int = 4) -> dict:
    """One plausible snapshot: sine waves for slow trends, noise for jitter."""
    phase = (index / max(total, 1)) * math.tau

    # Slow daily-ish drift plus a periodic spike so alerts eventually trigger.
    cpu = 22 + 14 * math.sin(phase) + 8 * math.sin(phase * 3.1) + random.uniform(-5, 5)
    if index == total - 1:
        cpu = random.uniform(86, 96)                    # closing spike
    cpu = max(0.4, min(99.0, cpu))

    ram = 48 + 9 * math.sin(phase * 0.7) + random.uniform(-3, 3)
    ram = max(1.0, min(99.0, ram))

    disk = 61 + 0.6 * index / max(total, 1) + random.uniform(-0.4, 0.4)
    disk = max(1.0, min(99.0, disk))

    total_mb = 16384
    processes = []
    for name, base_cpu, base_mem in random.sample(PROCESS_POOL, 5):
        processes.append({
            "pid": random.randint(200, 32000),
            "name": name,
            "cpu_percent": round(max(0.1, base_cpu + random.uniform(-3, 3)), 1),
            "mem_percent": round(max(0.1, base_mem + random.uniform(-1, 1)), 1),
        })
    processes.sort(key=lambda p: p["cpu_percent"], reverse=True)

    timestamp = datetime.now(timezone.utc) - timedelta(minutes=(total - index) * 5)

    return {
        "hostname": host,
        "timestamp": timestamp.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "cpu": {"usage_percent": round(cpu, 2), "cores": cores},
        "memory": {
            "total_mb": total_mb,
            "used_mb": int(total_mb * ram / 100),
            "usage_percent": round(ram, 2),
        },
        "disk": {"usage_percent": round(disk, 2), "total_gb": 120.0},
        "uptime": {
            "seconds": 86400 * 12 + index * 300,
            "human": "12d 4h 15m",
        },
        "load_average": {
            "one": round(cpu / 100 * cores * 1.15, 2),
            "five": round(cpu / 100 * cores * 0.95, 2),
            "fifteen": round(cpu / 100 * cores * 0.8, 2),
        },
        "top_processes": processes,
        "services": {
            "cron": "active",
            "ssh": "active",
            "docker": "active" if index % 7 else "inactive",
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Seed demo metrics into the health monitor")
    parser.add_argument("--url", default="http://127.0.0.1:8000", help="API base URL")
    parser.add_argument("--host", default="web-prod-01", help="hostname stamped on samples")
    parser.add_argument("--count", type=int, default=30, help="number of samples")
    parser.add_argument("--interval", type=float, default=0.05, help="delay between POSTs")
    parser.add_argument("--cores", type=int, default=4, help="core count reported")
    parser.add_argument("--spike", action="store_true", help="finish with /api/simulate-spike")
    parser.add_argument("--reset", action="store_true", help="ask the API for a health check first")
    args = parser.parse_args()

    endpoint = f"{args.url.rstrip('/')}/api/metrics"

    with httpx.Client(timeout=10.0) as client:
        # Fail fast with a clear message if the backend isn't running.
        try:
            health = client.get(f"{args.url.rstrip('/')}/api/health")
            health.raise_for_status()
            print(f"backend ok  ·  metrics={health.json().get('metrics_stored')}")
        except Exception as exc:  # noqa: BLE001
            print(f"error: cannot reach backend at {args.url}: {exc}", file=sys.stderr)
            print("hint: start it with 'uvicorn backend.app:app --port 8000'", file=sys.stderr)
            return 1

        sent = alerts = 0
        for i in range(args.count):
            payload = build_snapshot(i, args.count, args.host, args.cores)
            try:
                res = client.post(endpoint, json=payload)
                res.raise_for_status()
                body = res.json()
                alerts += body.get("alerts_created", 0)
                sent += 1
            except Exception as exc:  # noqa: BLE001
                print(f"  sample {i}: failed ({exc})", file=sys.stderr)
            time.sleep(max(0.0, args.interval))

        if args.spike:
            try:
                res = client.post(f"{args.url.rstrip('/')}/api/simulate-spike")
                res.raise_for_status()
                alerts += res.json().get("alerts_created", 0)
                print("simulated spike injected")
            except Exception as exc:  # noqa: BLE001
                print(f"  spike failed ({exc})", file=sys.stderr)

    print(f"seeded {sent}/{args.count} samples into {args.host} · {alerts} alert(s) raised")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
