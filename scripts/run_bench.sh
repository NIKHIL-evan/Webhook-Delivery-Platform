#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

API=2
WORKERS=2
MOCKS=4
RPS=2000
DURATION="60s"
MODE="open"
PRE_VUS=""
MAX_VUS=""
NO_RESTART=false

usage() {
  cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Options:
  --api <N>             Number of Uvicorn API workers (default: 2)
  --workers <N>         Number of delivery workers (default: 2)
  --mocks <N>           Number of mock destination servers starting at :9000 (default: 4)
  --rps <N>             Target arrival rate for k6 open mode (default: 2000)
  --duration <dur>      k6 open-mode duration (default: 60s)
  --mode <open|closed>  k6 scenario mode (default: open)
  --pre-vus <N>         Override k6 preAllocatedVUs (default: auto-sized in loadtest_k6.js)
  --max-vus <N>         Override k6 maxVUs (default: auto-sized via Little's Law)
  --no-restart          Skip restarting start_local.sh if already running
  -h, --help            Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --api)
      API="${2:?Missing value for --api}"
      shift 2
      ;;
    --workers)
      WORKERS="${2:?Missing value for --workers}"
      shift 2
      ;;
    --mocks)
      MOCKS="${2:?Missing value for --mocks}"
      shift 2
      ;;
    --rps)
      RPS="${2:?Missing value for --rps}"
      shift 2
      ;;
    --duration)
      DURATION="${2:?Missing value for --duration}"
      shift 2
      ;;
    --mode)
      MODE="${2:?Missing value for --mode}"
      shift 2
      ;;
    --pre-vus)
      PRE_VUS="${2:?Missing value for --pre-vus}"
      shift 2
      ;;
    --max-vus)
      MAX_VUS="${2:?Missing value for --max-vus}"
      shift 2
      ;;
    --no-restart)
      NO_RESTART=true
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [[ "$MODE" != "open" && "$MODE" != "closed" ]]; then
  echo "Invalid --mode '$MODE': must be 'open' or 'closed'." >&2
  exit 1
fi

stop_existing_stack() {
  local patterns=(
    "uvicorn app\.main:app"
    "app\.workers\.(delivery_worker|event_sink_worker|result_sink_worker|retry_runner|metrics_collector)"
    "/start_local\.sh"
  )

  port_8000_pids() {
    ss -ltnp '( sport = :8000 )' 2>/dev/null | grep -oE 'pid=[0-9]+' | cut -d= -f2 | sort -u || true
  }

  for pat in "${patterns[@]}"; do
    pkill -TERM -f "$pat" 2>/dev/null || true
  done
  for pid in $(port_8000_pids); do
    kill -TERM "$pid" 2>/dev/null || true
  done

  # Wait up to 5s for graceful shutdown, then force-kill any stubborn/orphaned processes
  for _ in $(seq 1 10); do
    local alive=false
    for pat in "${patterns[@]}"; do
      if pgrep -f "$pat" >/dev/null 2>&1; then
        alive=true
        break
      fi
    done
    if [[ -n "$(port_8000_pids)" ]]; then
      alive=true
    fi
    if [[ "$alive" == false ]]; then
      break
    fi
    sleep 0.5
  done

  for pat in "${patterns[@]}"; do
    while IFS= read -r pid; do
      [[ -n "$pid" ]] && pkill -KILL -P "$pid" 2>/dev/null || true
    done < <(pgrep -f "$pat" 2>/dev/null || true)
    pkill -KILL -f "$pat" 2>/dev/null || true
  done
  for pid in $(port_8000_pids); do
    kill -KILL "$pid" 2>/dev/null || true
  done
  sleep 0.5

  if [[ -z "$(port_8000_pids)" ]] && python3 -c "import socket; s=socket.socket(); s.settimeout(0.5); rc=s.connect_ex(('127.0.0.1', 8000)); s.close(); raise SystemExit(0 if rc != 0 else 1)"; then
    return 0
  fi

  echo "ERROR: Port 8000 is still in use after stopping existing processes." >&2
  exit 1
}

if [[ "$NO_RESTART" == false ]]; then
  echo "Stopping existing local API/worker processes..."
  stop_existing_stack

  echo "Starting ./start_local.sh (API_WORKERS=$API, DELIVERY_WORKERS=$WORKERS)..."
  API_WORKERS="$API" DELIVERY_WORKERS="$WORKERS" nohup ./start_local.sh > /tmp/webhook_platform_local.log 2>&1 &
  LOCAL_PID=$!

  echo "Waiting for http://localhost:8000/health/details..."
  READY=false
  for _ in $(seq 1 60); do
    if curl -sf --max-time 2 http://localhost:8000/health/details >/dev/null 2>&1; then
      READY=true
      break
    fi
    if ! kill -0 "$LOCAL_PID" 2>/dev/null; then
      echo "start_local.sh exited unexpectedly. Logs:" >&2
      cat /tmp/webhook_platform_local.log >&2
      exit 1
    fi
    sleep 0.5
  done

  if [[ "$READY" != true ]]; then
    echo "Timed out waiting for http://localhost:8000/health/details. Logs:" >&2
    tail -n 40 /tmp/webhook_platform_local.log >&2
    exit 1
  fi

  if ! curl -sf --max-time 2 http://localhost:8000/metrics | grep -q "^http_requests_total{"; then
    echo "ERROR: http://localhost:8000/metrics is missing http_requests_total after startup. Logs:" >&2
    tail -n 40 /tmp/webhook_platform_local.log >&2
    exit 1
  fi
fi

echo "Trimming Redis streams to 0 baseline..."
uv run python -c '
import asyncio
from app.core.redis_client import redis_client

async def trim_streams() -> None:
    for stream in ("webhook_events", "webhook_retry", "webhook_dlq"):
        await redis_client.xtrim(stream, maxlen=0, approximate=False)
    await redis_client.aclose()

asyncio.run(trim_streams())
'

START=$(date +%s)
echo "Running k6 (MODE=$MODE, RATE=$RPS, DURATION=$DURATION, MOCK_COUNT=$MOCKS)..."
K6_ENV_ARGS=(
  -e MODE="$MODE"
  -e RATE="$RPS"
  -e DURATION="$DURATION"
  -e MOCK_COUNT="$MOCKS"
)
if [[ -n "$PRE_VUS" ]]; then
  K6_ENV_ARGS+=(-e PRE_ALLOCATED_VUS="$PRE_VUS")
fi
if [[ -n "$MAX_VUS" ]]; then
  K6_ENV_ARGS+=(-e MAX_VUS="$MAX_VUS")
fi

k6 run \
  "${K6_ENV_ARGS[@]}" \
  --summary-trend-stats="avg,min,med,max,p(90),p(95),p(99)" \
  --summary-export=/tmp/k6_summary.json \
  loadtest/loadtest_k6.js

echo "Waiting 10s for final Prometheus scrapes..."
sleep 10
END=$(date +%s)

uv run python scripts/export_benchmark.py \
  --start "$START" \
  --end "$END" \
  --k6-summary /tmp/k6_summary.json \
  --note "api=${API}, workers=${WORKERS}, mocks=${MOCKS}, rps=${RPS}, duration=${DURATION}, mode=${MODE}"
