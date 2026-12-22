#!/usr/bin/env bash
#
# collect_metrics.sh - collect real Linux health metrics and POST them as JSON
# to the health-monitor FastAPI backend.
#
# Design goals
#   * Never abort because a service, binary, or permission is missing.
#   * Always emit *valid* JSON (all numbers sanitised, no NaN/empty values).
#   * If the API is unreachable, persist the payload to collector/fallback_metrics.json
#     so nothing is lost, and exit non-zero so cron can report a failure.
#
# Usage
#   ./collect_metrics.sh                     # collect + POST
#   API_URL=http://host:8000/api/metrics ./collect_metrics.sh
#   ./collect_metrics.sh --dry-run           # print JSON, do not POST
#   ./collect_metrics.sh --verbose           # extra logging to stderr
#
# Cron (every minute):
#   * * * * * /opt/linux-health-monitor/collector/collect_metrics.sh >> /var/log/health-collector.log 2>&1
#
set -uo pipefail

# ---------------------------------------------------------------------------
# Configuration (environment overridable)
# ---------------------------------------------------------------------------
API_URL="${API_URL:-http://127.0.0.1:8000/api/metrics}"
HOSTNAME_OVERRIDE="${HOSTNAME_OVERRIDE:-}"
CURL_TIMEOUT="${CURL_TIMEOUT:-5}"          # seconds; also used as --connect-timeout
SERVICE_LIST="${SERVICE_LIST:-cron ssh docker}"
CPU_SAMPLE_SECONDS="${CPU_SAMPLE_SECONDS:-1}"   # delta window for CPU usage

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
FALLBACK_FILE="${FALLBACK_FILE:-${SCRIPT_DIR}/fallback_metrics.json}"

DRY_RUN=0
VERBOSE=0
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN=1 ;;
    --verbose|-v) VERBOSE=1 ;;
    --help|-h) sed -n '2,30p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown argument: $arg" >&2; exit 2 ;;
  esac
done

log() { [ "$VERBOSE" -eq 1 ] && echo "[collector] $*" >&2 || true; }
warn() { echo "[collector][warn] $*" >&2; }

# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
have() { command -v "$1" >/dev/null 2>&1; }

# Clamp/validate a numeric string; print a safe fallback when invalid.
num_or() {
  local value="${1:-}" fallback="${2:-0}"
  # Accept ints and decimals, reject anything containing letters/empty input.
  if [[ "$value" =~ ^-?[0-9]+([.][0-9]+)?$ ]]; then
    printf '%s' "$value"
  else
    printf '%s' "$fallback"
  fi
}

# Escape a string for safe embedding inside a JSON double-quoted value.
json_escape() {
  local s="${1//\\/\\\\}"
  s="${s//\"/\\\"}"
  s="${s//$'\n'/\\n}"
  s="${s//$'\r'/\\r}"
  s="${s//$'\t'/\\t}"
  # Strip remaining control characters which are invalid in JSON strings.
  printf '%s' "$s" | tr -d '\000-\010\013\014\016-\037'
}

# ---------------------------------------------------------------------------
# CPU usage
#   Preferred: /proc/stat delta over CPU_SAMPLE_SECONDS (accurate, no tools).
#   Fallback : top -bn1, then /proc/loadavg-derived estimate.
# ---------------------------------------------------------------------------
read_cpu_counters() {
  # Prints: user nice system idle iowait irq softirq steal
  local line
  line="$(grep -m1 '^cpu ' /proc/stat 2>/dev/null)" || return 1
  # shellcheck disable=SC2086
  set -- $line
  shift # drop the "cpu" label
  echo "$@"
}

get_cpu_usage() {
  local c1 c2
  if [ -r /proc/stat ] && c1="$(read_cpu_counters)"; then
    sleep "$CPU_SAMPLE_SECONDS"
    if c2="$(read_cpu_counters)"; then
      # shellcheck disable=SC2086
      set -- $c1; local u1=${1:-0} n1=${2:-0} s1=${3:-0} i1=${4:-0} w1=${5:-0} q1=${6:-0} sq1=${7:-0} st1=${8:-0}
      # shellcheck disable=SC2086
      set -- $c2; local u2=${1:-0} n2=${2:-0} s2=${3:-0} i2=${4:-0} w2=${5:-0} q2=${6:-0} sq2=${7:-0} st2=${8:-0}

      local idle=$(( (i2 + w2) - (i1 + w1) ))
      local total=$(( (u2 + n2 + s2 + i2 + w2 + q2 + sq2 + st2) - (u1 + n1 + s1 + i1 + w1 + q1 + sq1 + st1) ))
      if [ "$total" -gt 0 ]; then
        # busy = total - idle ; percentage with 2 decimals using integer math
        local busy=$(( total - idle ))
        local pct=$(( busy * 10000 / total ))
        printf '%d.%02d' $(( pct / 100 )) $(( pct % 100 ))
        return 0
      fi
    fi
  fi

  # Fallback 1: top (busy box may lack it, or lack permission in containers)
  if have top; then
    local top_val
    top_val="$(LC_ALL=C top -bn1 2>/dev/null | awk -F'[, ]+' '/Cpu\(s\)|%Cpu/ {for(i=1;i<=NF;i++) if($i ~ /id/) {print $(i-1); exit}}')"
    if [[ "$top_val" =~ ^[0-9]+([.][0-9]+)?$ ]]; then
      awk -v v="$top_val" 'BEGIN{printf "%.2f", 100 - v}'
      return 0
    fi
  fi

  # Fallback 2: derived from 1-minute load average normalised by CPU count
  local cpus load pct
  cpus="$(nproc 2>/dev/null || echo 1)"
  cpus="$(num_or "$cpus" 1)"
  load="$(cut -d' ' -f1 /proc/loadavg 2>/dev/null || echo 0)"
  load="$(num_or "$load" 0)"
  pct="$(awk -v l="$load" -v c="$cpus" 'BEGIN{ if (c <= 0) c = 1; v = (l / c) * 100; if (v > 100) v = 100; printf "%.2f", v }')"
  warn "CPU usage computed from load average fallback"
  printf '%s' "$pct"
}

# ---------------------------------------------------------------------------
# Memory (prefers /proc/meminfo, so it works on minimal images)
# ---------------------------------------------------------------------------
get_memory() {
  local total_kb=0 avail_kb=0 used_kb=0
  if [ -r /proc/meminfo ]; then
    total_kb="$(awk '/^MemTotal:/{print $2; exit}' /proc/meminfo)"
    # MemAvailable is the realistic "free" figure (kernel >= 3.14)
    avail_kb="$(awk '/^MemAvailable:/{print $2; exit}' /proc/meminfo)"
    if [ -z "$avail_kb" ]; then
      # Older kernels: free + buffers + cached
      avail_kb="$(awk '/^MemFree:/{f=$2} /^Buffers:/{b=$2} /^Cached:/{c=$2} END{print f+b+c}' /proc/meminfo)"
    fi
  elif have free; then
    total_kb="$(free -k 2>/dev/null | awk '/^Mem:/{print $2}')"
    avail_kb="$(free -k 2>/dev/null | awk '/^Mem:/{print $7}')"
  fi

  total_kb="$(num_or "$total_kb" 0)"
  avail_kb="$(num_or "$avail_kb" 0)"
  used_kb=$(( total_kb - avail_kb ))
  [ "$used_kb" -lt 0 ] && used_kb=0

  local total_mb=$(( total_kb / 1024 ))
  local used_mb=$(( used_kb / 1024 ))
  local pct="0.00"
  if [ "$total_kb" -gt 0 ]; then
    pct="$(awk -v u="$used_kb" -v t="$total_kb" 'BEGIN{printf "%.2f", (u / t) * 100}')"
  fi

  MEM_TOTAL_MB="$total_mb"
  MEM_USED_MB="$used_mb"
  MEM_PERCENT="$(num_or "$pct" 0)"
}

# ---------------------------------------------------------------------------
# Disk (root filesystem). Uses df -P for portable single-line output.
# ---------------------------------------------------------------------------
get_disk() {
  local pct="0.00" used="0" total="0" avail="0"
  if have df; then
    local line
    line="$(df -P / 2>/dev/null | awk 'NR==2')"
    if [ -n "$line" ]; then
      pct="$(echo "$line" | awk '{gsub("%","",$5); print $5}')"
      total="$(echo "$line" | awk '{print $2}')"
      used="$(echo "$line" | awk '{print $3}')"
      avail="$(echo "$line" | awk '{print $4}')"
    fi
  fi
  DISK_PERCENT="$(num_or "$pct" 0)"
  DISK_TOTAL_KB="$(num_or "$total" 0)"
  DISK_USED_KB="$(num_or "$used" 0)"
  DISK_AVAIL_KB="$(num_or "$avail" 0)"
  # df reports 1K blocks whether or not we can read every directory.
  DISK_TOTAL_GB="$(awk -v v="$DISK_TOTAL_KB" 'BEGIN{printf "%.2f", v/1048576}')"
}

# ---------------------------------------------------------------------------
# Uptime + load average
# ---------------------------------------------------------------------------
get_uptime() {
  local seconds=0
  if [ -r /proc/uptime ]; then
    seconds="$(awk '{printf "%d", $1}' /proc/uptime 2>/dev/null)"
  elif have uptime; then
    # Very rough parse of "up 3 days, 2:11" style output
    seconds="$(awk -F'up ' '{print $2}' <<<"$(uptime 2>/dev/null)" | awk -F, '{
        d=0; h=0; m=0;
        if ($1 ~ /day/) { gsub(/[^0-9]/,"",$1); d=$1+0; hh=$2; }
        else { hh=$1 }
        split(hh, t, ":");
        if (length(t) == 2) { h=t[1]+0; m=t[2]+0 } else { h=t[1]+0 }
        print d*86400 + h*3600 + m*60
      }')"
  fi
  UPTIME_SECONDS="$(num_or "$seconds" 0)"

  local days=$(( UPTIME_SECONDS / 86400 ))
  local hours=$(( (UPTIME_SECONDS % 86400) / 3600 ))
  local mins=$(( (UPTIME_SECONDS % 3600) / 60 ))
  if [ "$days" -gt 0 ]; then
    UPTIME_HUMAN="${days}d ${hours}h ${mins}m"
  elif [ "$hours" -gt 0 ]; then
    UPTIME_HUMAN="${hours}h ${mins}m"
  else
    UPTIME_HUMAN="${mins}m"
  fi

  local load="0.00 0.00 0.00"
  [ -r /proc/loadavg ] && load="$(awk '{print $1, $2, $3}' /proc/loadavg 2>/dev/null)"
  [ -z "$load" ] && load="0.00 0.00 0.00"
  # shellcheck disable=SC2086
  set -- $load; local l1=${1:-0} l5=${2:-0} l15=${3:-0}
  LOAD_1="$(num_or "$l1" 0)"
  LOAD_5="$(num_or "$l5" 0)"
  LOAD_15="$(num_or "$l15" 0)"
}

# ---------------------------------------------------------------------------
# Top CPU consuming processes (top 5)
#   ps is used instead of top so it is deterministic and non-interactive.
#   Falls back to an empty array when ps is unavailable.
# ---------------------------------------------------------------------------
TOP_PROCESSES_JSON="[]"
get_top_processes() {
  if ! have ps; then
    warn "ps not found; skipping process list"
    return 0
  fi
  local raw
  raw="$(LC_ALL=C ps -eo pid=,comm=,pcpu=,pmem= --sort=-pcpu 2>/dev/null | head -n 5)"
  # BusyBox ps lacks those flags; retry with the portable form.
  if [ -z "$raw" ]; then
    raw="$(LC_ALL=C ps -eo pid,comm,pcpu,pmem 2>/dev/null | sed 1d | sort -k3 -nr | head -n 5)"
  fi
  [ -z "$raw" ] && return 0

  local items="" pid name cpu mem
  while read -r pid name cpu mem; do
    [ -z "${pid:-}" ] && continue
    pid="$(num_or "$pid" 0)"
    cpu="$(num_or "$cpu" 0)"
    mem="$(num_or "$mem" 0)"
    name="$(json_escape "${name:-unknown}")"
    [ -n "$items" ] && items="${items},"
    items="${items}{\"pid\":${pid},\"name\":\"${name}\",\"cpu_percent\":${cpu},\"mem_percent\":${mem}}"
  done <<<"$raw"
  [ -n "$items" ] && TOP_PROCESSES_JSON="[${items}]"
}

# ---------------------------------------------------------------------------
# Service status
#   Reported as one of: active | inactive | failed | unknown | not-installed
#   Never fails the script; honours both systemd and SysV layouts, and works
#   inside containers where systemctl exists but the bus is unreachable.
# ---------------------------------------------------------------------------
# Does a unit/init script for this service exist at all?
# `systemctl is-active` returns "inactive" (rc=4) even for units that were never
# installed, so existence has to be checked separately before we can honestly
# report "not-installed".
unit_exists() {
  local svc="$1" dir
  # 1. systemd's own view (returns 0 only when the unit is known)
  systemctl cat "${svc}.service" >/dev/null 2>&1 && return 0
  systemctl list-unit-files --no-pager 2>/dev/null \
    | grep -qE "^${svc}(\.service|\.socket)[[:space:]]" && return 0
  # 2. Unit files on disk (works without a running systemd / D-Bus)
  for dir in /etc/systemd/system /lib/systemd/system /usr/lib/systemd/system; do
    [ -e "${dir}/${svc}.service" ] && return 0
  done
  # 3. SysV / init.d style
  [ -x "/etc/init.d/${svc}" ] && return 0
  return 1
}

service_status() {
  local svc="$1" state=""

  if have systemctl; then
    state="$(systemctl is-active "$svc" 2>/dev/null | head -n1)"
    case "$state" in
      # Genuinely running or transitioning: trust it.
      active|activating|reloading|deactivating) ;;
      # "failed" only ever comes back for a unit systemd knows about.
      failed) ;;
      # "inactive"/"unknown" are also returned for units that do not exist,
      # so decide between "installed but stopped" and "not installed".
      inactive|unknown|"")
        if unit_exists "$svc"; then
          # Unit is installed; if systemd is unreachable we cannot know more.
          case "$state" in
            inactive) state="inactive" ;;
            *)        state="unknown" ;;
          esac
        else
          state="not-installed"
        fi
        ;;
      *) state="unknown" ;;
    esac
  elif have service; then
    if service "$svc" status >/dev/null 2>&1; then
      state="active"
    elif unit_exists "$svc"; then
      state="inactive"
    else
      state="not-installed"
    fi
  elif unit_exists "$svc"; then
    # Init script present but no service manager to query it: report stopped.
    state="inactive"
  else
    state="not-installed"
  fi

  # Last-resort sanity: a running process with that exact name means it is up,
  # even when no unit file exists (common for manually started daemons).
  if [ "$state" != "active" ] && have pgrep && pgrep -x "$svc" >/dev/null 2>&1; then
    state="active"
  fi

  printf '%s' "$state"
}

SERVICES_JSON="{}"
get_services() {
  local out="" svc st
  for svc in $SERVICE_LIST; do
    st="$(service_status "$svc")"
    [ -n "$out" ] && out="${out},"
    out="${out}\"$(json_escape "$svc")\":\"$(json_escape "$st")\""
  done
  SERVICES_JSON="{${out}}"
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
main() {
  local cpu_percent
  cpu_percent="$(get_cpu_usage 2>/dev/null)"
  cpu_percent="$(num_or "$cpu_percent" 0)"

  MEM_TOTAL_MB=0; MEM_USED_MB=0; MEM_PERCENT="0.00"
  get_memory

  DISK_PERCENT="0.00"; DISK_TOTAL_GB="0.00"; DISK_USED_KB=0; DISK_AVAIL_KB=0
  get_disk

  UPTIME_SECONDS=0; UPTIME_HUMAN="0m"; LOAD_1=0; LOAD_5=0; LOAD_15=0
  get_uptime

  get_top_processes
  get_services

  local host="${HOSTNAME_OVERRIDE:-$(hostname 2>/dev/null || echo unknown)}"
  host="$(json_escape "$host")"

  # Timestamp: ISO-8601 UTC (portable across GNU/BSD via python-free fallback)
  local ts
  ts="$(date -u +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || echo "")"
  [ -z "$ts" ] && ts="$(date -u 2>/dev/null || echo unknown)"

  local per_core="${PER_CORE:-$(nproc 2>/dev/null || echo 1)}"
  per_core="$(num_or "$per_core" 1)"

  local payload
  payload="$(cat <<JSON
{
  "hostname": "${host}",
  "timestamp": "${ts}",
  "cpu": {
    "usage_percent": ${cpu_percent},
    "cores": ${per_core}
  },
  "memory": {
    "total_mb": ${MEM_TOTAL_MB},
    "used_mb": ${MEM_USED_MB},
    "usage_percent": ${MEM_PERCENT}
  },
  "disk": {
    "mount": "/",
    "usage_percent": ${DISK_PERCENT},
    "total_gb": ${DISK_TOTAL_GB},
    "used_kb": ${DISK_USED_KB},
    "available_kb": ${DISK_AVAIL_KB}
  },
  "uptime": {
    "seconds": ${UPTIME_SECONDS},
    "human": "${UPTIME_HUMAN}"
  },
  "load_average": {
    "one": ${LOAD_1},
    "five": ${LOAD_5},
    "fifteen": ${LOAD_15}
  },
  "top_processes": ${TOP_PROCESSES_JSON},
  "services": ${SERVICES_JSON}
}
JSON
)"

  if [ "$DRY_RUN" -eq 1 ]; then
    printf '%s\n' "$payload"
    return 0
  fi

  # ---------------------------------------------------------------------
  # Ship it. curl -f makes HTTP 4xx/5xx a failure so we can fall back.
  # ---------------------------------------------------------------------
  if ! have curl; then
    warn "curl is not installed; saving payload to ${FALLBACK_FILE}"
    save_fallback "$payload"
    return 1
  fi

  local -a auth_headers=()
  if [ -n "${API_KEY:-}" ]; then
    auth_headers=(-H "X-API-Key: ${API_KEY}")
  fi

  local response http_code
  response="$(printf '%s' "$payload" | curl -sS -f \
      --connect-timeout "$CURL_TIMEOUT" --max-time "$CURL_TIMEOUT" \
      -H 'Content-Type: application/json' "${auth_headers[@]}" \
      -X POST --data-binary @- \
      -w '\n%{http_code}' "$API_URL" 2>&1)"
  local curl_rc=$?
  http_code="$(printf '%s' "$response" | tail -n1)"

  if [ "$curl_rc" -eq 0 ]; then
    log "metrics delivered (HTTP ${http_code})"
    echo "[collector] $(date -u +%FT%TZ) metrics sent from $(hostname 2>/dev/null || echo unknown) -> HTTP ${http_code}"
    return 0
  fi

  warn "API unreachable at ${API_URL} (curl exit ${curl_rc}): $(printf '%s' "$response" | head -n1)"
  save_fallback "$payload"
  return 1
}

# Atomically persist the payload so a reader never sees a partial file.
save_fallback() {
  local payload="$1" tmp
  tmp="$(mktemp "${FALLBACK_FILE}.XXXXXX" 2>/dev/null)" || {
    warn "cannot create temp file next to ${FALLBACK_FILE}"
    return 1
  }
  if printf '%s\n' "$payload" >"$tmp" 2>/dev/null; then
    mv -f "$tmp" "$FALLBACK_FILE" 2>/dev/null && \
      echo "[collector] $(date -u +%FT%TZ) payload buffered to ${FALLBACK_FILE}" >&2
  else
    rm -f "$tmp" 2>/dev/null
    warn "failed to write ${FALLBACK_FILE} (permissions?)"
  fi
}

main "$@"
exit $?
