#!/bin/bash
trap 'kill $(jobs -p) 2>/dev/null || true' EXIT

API_WORKERS="${API_WORKERS:-2}"
DELIVERY_WORKERS="${DELIVERY_WORKERS:-2}"

echo "Starting Webhook Delivery Platform using uv (API_WORKERS=$API_WORKERS, DELIVERY_WORKERS=$DELIVERY_WORKERS)..."

# 1. Start the API with configured worker processes
echo "Starting API ($API_WORKERS workers)..."
rm -rf /tmp/prometheus_multiproc && mkdir -p /tmp/prometheus_multiproc
PROMETHEUS_MULTIPROC_DIR=/tmp/prometheus_multiproc uv run uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers "$API_WORKERS" --no-access-log --http httptools --loop uvloop &

# 2. Start Delivery Workers
echo "Starting $DELIVERY_WORKERS Delivery Workers..."
for ((i = 1; i <= DELIVERY_WORKERS; i++))
do
   METRICS_PORT=$((9110 + i)) WORKER_NAME="delivery-$i" uv run python -m app.workers.delivery_worker "delivery-$i" &
done

# 3. Start the Event Sink Worker (PostgreSQL Ingestion)
echo "Starting Event Sink Worker..."
uv run python -m app.workers.event_sink_worker &

# 4. Start the Results Sink Worker (Delivery Attempt Ingestion)
echo "Starting Results Sink Worker..."
uv run python -m app.workers.result_sink_worker &

# 5. Start the Retry Scheduler
echo "Starting Retry Scheduler..."
uv run python -m app.workers.retry_runner &

# 6. Start the Redis Metrics Collector (:9101) if not already running
if curl -sf --max-time 1 http://127.0.0.1:9101/metrics >/dev/null 2>&1 || pgrep -f "app\.workers\.metrics_collector" >/dev/null 2>&1; then
   echo "Redis Metrics Collector (:9101) already running."
else
   echo "Starting Redis Metrics Collector (:9101)..."
   uv run python -m app.workers.metrics_collector &
fi

echo "All processes started. Press Ctrl+C to stop all."

wait