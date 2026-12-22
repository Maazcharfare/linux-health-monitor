# ---------------------------------------------------------------------------
# Linux Health Monitor - FastAPI backend image
# The container runs the API + dashboard. The bash collector is included so
# the same image can also run as the cron-driven agent (see docker-compose).
# ---------------------------------------------------------------------------
FROM python:3.12-slim

# Predictable, unbuffered Python output in container logs
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DB_PATH=/data/metrics.db \
    PORT=8000

# Runtime tools the collector needs: curl for POSTing, procps for ps/free.
# --no-install-recommends keeps the image small.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      curl \
      procps \
      ca-certificates \
      tzdata \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Dependencies first so the layer caches across source edits
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Application source
COPY backend /app/backend
COPY frontend /app/frontend
COPY collector /app/collector

RUN chmod +x /app/collector/collect_metrics.sh \
 && mkdir -p /data \
 && useradd --create-home --uid 1000 monitor \
 && chown -R monitor:monitor /app /data

USER monitor

# SQLite lives on a mounted volume so data survives container restarts
VOLUME ["/data"]
EXPOSE 8000

# The health endpoint opens the DB, so this checks the full stack
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD curl -fsS http://127.0.0.1:8000/api/health || exit 1

CMD ["uvicorn", "backend.app:app", "--host", "0.0.0.0", "--port", "8000", "--proxy-headers"]
