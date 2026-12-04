# Webhook Delivery Platform

A multi-tenant webhook delivery service, in the style of the infrastructure behind Stripe or GitHub webhooks: clients submit events through an API, and the platform delivers each one as a signed HTTP request to the customer's endpoint, **at least once**, with idempotency, rate limiting, circuit breaking, retries, DLQ, observability, and full delivery history.

Built with **FastAPI · Redis Streams · PostgreSQL · aiohttp · Prometheus · Grafana**, and scaled one measured bottleneck at a time.

---

## Highlights

### Ingestion & Redis Optimizations (Rounds 1 & 2)

| | Before | Current | Change | Round |
|---|---|---|---|---|
| **API CPU per request** (fixed 3,000 req/s) | 1.27 ms | **0.43 ms** | **−66% (3.0× cheaper)** | 2 |
| **Max ingestion throughput** (API only, 1,000 VUs) | 5,082 req/s | **13,508 req/s** | **2.66×** | 2 |
| p95 latency at 3,000 req/s (API only) | 4.57 ms | **1.31 ms** | −71% | 2 |
| API cores needed at 20,000 events/s (at 70% busy) | ~36 | **~12** | −67% | 2 |
| **Redis CPU per event** (API side) | 120 µs | **~50 µs** | **−58%** | 1 |
| Redis round trips per event (whole pipeline) | 14 | **~3** | −79% | 1 |

*Rounds 1 & 2 rows are same-session A/B comparisons on a 16-thread laptop.*

### Full-Pipeline End-to-End Benchmarks (Round 6)

| Config (`api / w / mocks`) & Target | Actual / Peak RPS | Dropped / Failed | k6 `avg / p95` | Delivery `p50 / p95` avg | Redis CPU max (ops/s) | Host CPU max | Source |
|---|---|---|---|---|---|---|---|
| `6 / 6 / 4` @ 4,000 (pre-`64d9d48`) | 3,990.4 / 4,009.6/s | 0 / 0 | 21.4 / 101.5 ms | 2.93 / 11.18 ms | 46.77% (51,331/s) | 93.00% | [run_20261201_075001.json](benchmarks/run_20261201_075001.json) |
| `6 / 6 / 4` @ 4,000 (post-`64d9d48`) | 3,991.2 / 4,025.1/s | 0 / 0 | **16.8 / 82.6 ms** | **2.83 / 10.25 ms** | 48.12% (51,704/s) | 90.96% | [run_20261204_160648.json](benchmarks/run_20261204_160648.json) |
| `7 / 4 / 4` @ 4,500 | 4,491.8 / 4,500.7/s | 0 / 0 | **13.3 / 64.1 ms** | 2.89 / 11.05 ms | 47.21% (55,736/s) | 92.18% | [run_20261204_161242.json](benchmarks/run_20261204_161242.json) |
| `10 / 2 / 2` @ 5,000 | 4,988.6 / 5,006.2/s | 123 / 0 | **8.2 / 33.9 ms** | 20.91 / 102.91 ms | 39.92% (52,757/s) | 87.01% | [run_20261204_163212.json](benchmarks/run_20261204_163212.json) |
| **`10 / 3 / 2` @ 5,500 (clean peak)** | **5,488.2 / 5,543.9/s** | **101 / 0** | **35.2 / 143.2 ms** | 36.58 / 159.96 ms | 43.52% (59,509/s) | **98.39%** | [run_20261204_163509.json](benchmarks/run_20261204_163509.json) |
| `10 / 3 / 2` @ 6,000 (CPU wall) | 5,929.9 / 6,022.2/s | 2,754 / 0 | 118.0 / 290.9 ms | 138.59 / 413.53 ms | **55.65%** (58,586/s) | **99.59%** | [run_20261204_163624.json](benchmarks/run_20261204_163624.json) |

*60s open-model runs on a 16-thread machine (`0 ms` mock latency). Optimal fast-endpoint Python process ratio is `~3 API : 1 Delivery` (`10+3` vs `6+6` lifted the clean ceiling +37.5% from `4,000 → 5,500` RPS). At the `6,000` RPS wall, all 16 host cores hit `99.59%` while Redis still sat at `55.65%` of a single core—motivating the upcoming Go hot-path rewrite (`S4`).*

**Correctness & reliability fixes built along the way:**
- a race that could silently lose an accepted event
- a worker that died permanently on a Redis hiccup
- revoked API keys that kept working for 5 minutes
- event streams that grew in memory forever
- a **40 ms stall** on responses over busy connections (Nagle + delayed ACK)
- a per-endpoint lock table that grew forever
- `/events` 404s that skipped rate limiting and always hit the database
- a fixed-window rate limiter that allowed **2× the limit** at window edges
- noisy-neighbor bursts starving healthy tenants or DDoSing slow endpoints on worker scale-up

---

## What it does

1. A tenant registers an **endpoint** (a URL) and gets an **API key**.
2. The tenant sends `POST /events` with a JSON payload and an optional **idempotency key**.
3. The API answers `202 Accepted` in **under a millisecond** (p50 0.65 ms at 3,000 req/s), without touching the database, and stores canonical sorted `orjson` payload bytes in Redis.
4. **Delivery workers** pull batches up to their available concurrency slots, sign the payload bytes with **HMAC-SHA256**, and POST concurrently via `aiohttp`—with cluster-aware per-endpoint caps, local circuit breakers, `4xx` fast-fail to DLQ, `429` `Retry-After` handling, and Redis-native exponential backoff.
5. Every event and every delivery attempt is persisted to PostgreSQL in batches of 500, while Prometheus and Grafana scrape metrics out-of-band without adding Redis write load.

---

## Architecture

```mermaid
flowchart LR
    C["Client"] -->|"POST /events"| API["FastAPI API (API_WORKERS uvicorn, httptools + uvloop + orjson)"]
    API -->|"1 Lua call: token bucket + idempotency + XADD"| S[("Redis stream: webhook_events")]
    S -->|"XREADGROUP (free_slots)"| W["Delivery workers (aiohttp, circuit breaker, dynamic cap)"]
    W -->|"signed HTTP POST"| D["Customer endpoint"]
    W -->|"MULTI/EXEC (500-batch): results / deferred / dlq + XACK"| R[("Redis: webhook_results / deferred / webhook_dlq")]
    RR["Retry runner: LUA_MOVER_SCRIPT + XAUTOCLAIM + MINID trimmer"] -.->|"webhook_retry / reclaim / trim"| S
    RR -.-> R
    S -->|"batches of 500"| ES["Event sink"]
    R -->|"batches of 500"| RS["Result sink"]
    ES --> PG[("PostgreSQL")]
    RS --> PG
    P["Prometheus + Grafana Mission Control"] -.->|"scrape /metrics"| API
    P -.->|"scrape :9111+"| W
    P -.->|"scrape :9101 / :9102 / :9121"| S
```

**Key properties**

- **No database on the write path.** The API authenticates from a two-level cache, validates the endpoint from an in-process cache, and enqueues to Redis. PostgreSQL is written asynchronously by sink workers in batches of 500.
- **Fat messages with canonical serialization.** The API serializes `payload` once with `orjson` (`OPT_SORT_KEYS`); delivery workers encode and HMAC-sign those exact bytes inline with zero extra JSON round-trips or DB queries.
- **Consumer groups.** Delivery (`delivery_workers`) and persistence (`ingestion_workers`, `results_ingestion_workers`) are separate groups, so they scale and fail independently.
- **At-least-once delivery.** Startup PEL ghost recovery (`read_id="0"`), `XAUTOCLAIM` sweeping (`min_idle_time=30000`), and `MULTI`/`EXEC` result+ACK transactions prevent silent event loss.
- **Stateless API & workers.** Rate limits, idempotency, streams, and cluster heartbeats live in Redis; more API or worker nodes can sit behind a load balancer without shared memory.
- **Pull-model observability.** API (`:8000/metrics`), delivery workers (`:9111+`), `metrics_collector.py` (`:9101`), `node_exporter` (`:9102`), and `redis_exporter` (`:9121`) expose Prometheus endpoints scraped every 5s into Grafana.

### Life of one event

| Step | Where | Redis trips |
|---|---|---|
| Hash the API key, look up the tenant | L1 in-process cache (30 s), L2 Redis (5 min), then Postgres | ~0 (L1 hit rate 99.5% under load) |
| Validate the endpoint | in-process cache (single-flight loads, 404s cached for 60 s) | 0 |
| Canonical `orjson` dump + rate limit → idempotency check → enqueue → remember key | **one atomic Lua script** | 1 |
| Read event, inline HMAC-SHA256 sign, POST via `aiohttp` | delivery worker (`CONCURRENCY_POOL_SIZE=1000`, local circuit breaker) | 1 (batched `XREADGROUP`) |
| Record result / schedule retry or DLQ + ACK | **one `MULTI`/`EXEC` transaction** (batched up to 500) | ~0.01–1 |
| Persist event and result | sink workers, batched (500) | ~0.01 |

---

## Engineering decisions

Each decision was made against measured numbers, and each has a known condition under which I would change it.

### Round 1: Redis cost per event

1. **Fewer Redis round trips, not just fewer commands.** `redis-benchmark` showed ~4.1 µs per single command vs ~0.4 µs pipelined (`-P 16`): ~90% of a trip's cost is the envelope. Optimizing trips dropped Redis work from **14 → ~3 per event**.
2. **Legacy 1s in-memory metrics flush → replaced by Prometheus in Round 6.** Moving 5 per-event metrics trips into 1s in-memory flushes raised ingestion +39%, and Round 6 removed Redis metric writes entirely by moving to pull-based `/metrics` scraping.
3. **Atomic Lua ingest script (Order B: duplicates over losses).** Reads idempotency key, runs `XADD`, and writes the idempotency key *last* so a mid-script failure produces at worst a duplicate on retry, never a lost event.
4. **`MULTI`/`EXEC` where no decision is needed, Lua only where one is.** `commandstats` showed ~23 µs Lua overhead per call, so worker result+ACK uses `MULTI`/`EXEC`.
5. **Two-level tenant cache with bounded revocation.** L1 (30 s) + L2 (5 min) cuts ~25% of Redis trips at 20k, and key revocation invalidates L1 and `DEL`s L2.
6. **Safe `MINID` stream trimming.** `retry_runner.py` computes the oldest unread/pending ID across all consumer groups every 10s (`XTRIM MINID ~`) so memory stays bounded without losing backlogged events.

### Round 2: API CPU per request

7. **Pure ASGI `TraceMiddleware`.** `py-spy` showed Starlette's `BaseHTTPMiddleware` cost ~0.40 ms/request; a pure ASGI closure saved **0.38 ms** (48% of Round 2 savings).
8. **Explicit server flags (`--no-access-log --http httptools --loop uvloop`).** `--no-access-log` saved ~0.12–0.21 ms, `httptools` beat `h11` 26.7× in isolated parsing, and `uvloop` set `TCP_NODELAY` unconditionally—eliminating a **40 ms Nagle + delayed-ACK stall** and lifting closed throughput from 7,585 → 10,127 req/s.
9. **Single-flight endpoint cache + negative caching.** Removed per-request `get_db()` sessions (**−26% CPU**, 0.590 → 0.437 ms), coalesced concurrent misses via `asyncio.Task` + `asyncio.shield`, and rate-limited cached 404s.
10. **Token bucket in shared Lua (`TIME`).** Eliminated 2× fixed-window edge bursts and 59 s lockouts at +0.5 µs Redis cost.
11. **Open-model + closed-model benchmarking.** Closed tests find max saturation throughput; fixed-rate `MODE=open` measures true CPU cost and unqueued latency.

### Round 3: Delivery concurrency, backpressure & tenant isolation

12. **Just-in-time `free_slots` backpressure (`aiohttp`, `CONCURRENCY_POOL_SIZE=1000`).** Workers only fetch `min(CONCURRENCY_POOL_SIZE - len(inflight), 1000)` messages from Redis instead of buffering unbounded tasks in RAM; startup reads `"0"` first to clear PEL ghosts.
13. **Cluster-aware dynamic per-endpoint cap (`GLOBAL_ENDPOINT_CAP=1000`).** Every 5s heartbeat (`cluster:active_workers` ZSET), workers divide `1000` by surviving peer count and defer excess messages for a single endpoint to the `deferred` ZSET (`5–6s` jitter), preventing noisy neighbors and worker scale-up DDoS.

### Round 4: Failure handling

14. **Redis-native exponential backoff & DLQ.** Failed attempts (`< 5`) are scheduled in `deferred` (`5s, 10s, 20s, 40s + jitter`) and promoted atomically to `webhook_retry` by `LUA_MOVER_SCRIPT` (`0.1s` poll); exhausted events move to `webhook_dlq`.
15. **Local circuit breakers & HTTP status routing.** `5xx`/timeouts trip a `30s` per-worker circuit breaker (`503` fast-fail); non-429 `4xx` responses fast-fail straight to `webhook_dlq`; `429` honors `Retry-After`.

### Round 6: Observability, hot-path cleanup & automated benchmarks

16. **Prometheus pull observability + Grafana Mission Control as code.** API `/metrics` uses a pure ASGI `PrometheusMiddleware` + `PROMETHEUS_MULTIPROC_DIR` (`MultiProcessCollector`); `metrics_collector.py` (`:9101`) polls stream lengths, `deferred` ZSET size, and `XPENDING`; `node_exporter` (`:9102`, `network_mode: host`) and `redis_exporter` (`:9121`) expose VM and Redis engine saturation. Legacy Redis `metrics:*` writes and `GET /metrics/summary` were removed.
17. **Eliminated `asyncio.to_thread` & triple JSON conversions.** Canonical `orjson` serialization happens once at `POST /events`, and `delivery_worker.py` HMAC-signs those bytes inline—removing thread-pool queue contention and 3× JSON round-trips per event.

### Architecture choices

- **Redis Streams over Kafka or RabbitMQ (for now).** Single-core Redis already handles `~64k ops/s` at only `47.5%` CPU in full-pipeline tests; Python host CPU saturated first. Sharding/Cluster or Kafka only becomes necessary once compute (e.g. a Go hot-path rewrite) pushes Redis to 100%.
- **SHA-256 for API keys, not bcrypt.** Keys are 256 random bits; deterministic SHA-256 is indexable and costs ~1 µs vs ~100 ms.

---

## Performance

The full chronological record of every experiment, profile, and measurement is in [`docs/scaling-journal.md`](docs/scaling-journal.md).

**Round 2 API ingestion ladder (API only, open model @ 3,000 req/s, 0 failed):**

| Step | CPU / request | p50 / p95 |
|---|---|---|
| Start (end of Round 1) | 1.268 ms | 1.57 / 4.57 ms |
| + pure ASGI middleware | 0.864 ms | 1.04 / 2.00 ms |
| + no access log | 0.747 ms | 0.92 / 1.84 ms |
| + httptools | 0.621 ms | 0.78 / 1.58 ms |
| + uvloop | 0.575 ms | 0.74 / 1.52 ms |
| + endpoint cache | 0.436 ms | 0.65 / 1.26 ms |
| + token bucket | **0.428 ms** | **0.65 / 1.31 ms** |

Closed max ingestion throughput (12 uvicorn workers, API only): **5,082 → 13,508 req/s** (`p95`: 259 → 128.5 ms).

**Honest scope**
- Full-pipeline benchmarks (`API + delivery + sinks + Redis + Postgres`) saturated Python host CPU at **~3,500 RPS** on 8 dedicated vCPUs (`~39%` Redis CPU, pre-`64d9d48`) and peaked cleanly at **5,488 RPS** (`api=10, workers=3`, `98.4%` host CPU, `43.5%` Redis CPU) before hitting the **6,000 RPS** 16-thread wall (`99.6%` host CPU, **`55.65%` Redis CPU**).
- `mock_destination.py` defaults to `delay_ms=0`; set `DELAY_MS=50..200` (or `dynamic_latency: true`, ~332 ms mean) to test high in-flight socket concurrency and `GLOBAL_ENDPOINT_CAP` backpressure.

---

## Guarantees and failure modes

| If this fails... | What happens |
|---|---|
| Redis fails during ingestion | client gets `5xx` and retries; `202` is sent only after `XADD` |
| Ingest Lua fails halfway | at worst a duplicate on retry, never a lost event |
| Tenant exceeds rate limit | `429` with `Retry-After`; token bucket refills smoothly |
| Endpoint cache stampede | single-flight `asyncio.Task` runs one DB query; others wait via `shield` |
| Delivery worker crashes mid-flight | startup `"0"` read + `XAUTOCLAIM` (`30s` idle) redeliver pending entries |
| Worker crashes after HTTP POST, before ACK | redelivery (receivers should deduplicate by event ID) |
| Destination returns `5xx` or times out | `30s` local circuit breaker opens (`503` fast-fail) + exponential backoff (`5s..40s`) |
| Destination returns `4xx` (except `429`) | fast-fails straight to `webhook_dlq` without burning retries |
| Consumer group falls behind | `MINID` trimmer waits for the slowest group; nothing is lost |

---

## Known limitations and roadmap

| Round | Focus | Status |
|---|---|---|
| 1 | Redis cost per event | ✅ done |
| 2 | API CPU per request | ✅ done |
| 3 | Delivery concurrency, backpressure & dynamic per-endpoint cap | ✅ done |
| 4 | Failure handling: backoff, `deferred` ZSET, circuit breakers, DLQ, status routing | ✅ done |
| 5 | PostgreSQL at scale: partitioning, retention, sink worker scaling (`2+` per group), PgBouncer | needed above 4k–5k RPS |
| 6 | Observability & automated benchmarking (Prometheus, Grafana Mission Control, `run_bench.sh`) | ✅ done |
| 7 | Production deployment & control-plane auth | planned |
| S4 | Go rewrite of the delivery & ingest hot paths (pushing Redis from 55.6% → 100%) | **next** |

**Other known gaps:**
- Endpoint cache (5 min TTL) is not invalidated on endpoint update/delete, and a negative-cached `404` persists up to 60 s after endpoint creation.
- Local circuit breakers (`local_circuit_breakers`) are per worker process rather than shared across workers.
- `event_sink_worker` and `result_sink_worker` currently run as single processes (`1` consumer each in `start_local.sh`).
- Admin/control-plane routes (`/tenants`, `/api-keys`, etc.) are unauthenticated.

---

## Running locally

**Prerequisites:** Docker, [uv](https://docs.astral.sh/uv/), and [k6](https://k6.io/) for load tests.

```bash
# 1. Start PostgreSQL, Redis, Prometheus, Grafana (auto-provisioned Mission Control), node_exporter, and redis_exporter
docker compose up -d

# 2. Configure (.env in the project root)
cat > .env << 'EOF'
DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5432/webhooks
REDIS_URL=redis://localhost:6379/0
EOF

# 3. Install dependencies and apply migrations
uv sync
uv run alembic upgrade head

# 4. Start mock receiver(s) (ports 9000–9003 match run_bench.sh default --mocks 4)
for p in 9000 9001 9002 9003; do
  uv run uvicorn loadtest.mock_destination:app --port "$p" --no-access-log --loop uvloop --http httptools &
done

# 5. Start the platform (API, delivery workers, sinks, retry runner, metrics collector)
API_WORKERS=2 DELIVERY_WORKERS=2 ./start_local.sh
```

- **Grafana Mission Control:** `http://localhost:3000/` (`admin` / `admin`) — Prometheus datasource and `Mission Control` dashboard are auto-provisioned via `grafana/provisioning/`.
- **Prometheus UI:** `http://localhost:9090/`

**Send your first webhook:**

```bash
# Create a tenant (returns id and signing_secret)
curl -s -X POST localhost:8000/tenants -H "Content-Type: application/json" \
  -d '{"name":"demo","rate_limit":1000}'

# Create an API key for it
curl -s -X POST localhost:8000/tenants/<TENANT_ID>/api-keys -H "Content-Type: application/json" \
  -d '{"name":"demo-key"}'

# Configure mock receiver secret (if testing locally on :9000)
curl -s -X POST localhost:9000/config -H "Content-Type: application/json" \
  -d '{"secret":"<SIGNING_SECRET>","delay_ms":0}'

# Register an endpoint
curl -s -X POST localhost:8000/endpoints -H "Content-Type: application/json" \
  -H "API-Key: <API_KEY>" -d '{"url":"http://localhost:9000/webhook"}'

# Send an event
curl -s -X POST localhost:8000/events -H "Content-Type: application/json" \
  -H "API-Key: <API_KEY>" \
  -d '{"endpoint_id":"<ENDPOINT_ID>","idempotency_key":"order-42","payload":{"order_id":42}}'

# Check mock delivery stats & platform health
curl -s localhost:9000/stats
curl -s localhost:8000/health/details
```

**Automated benchmarks & load tests:**

```bash
# One-command benchmark: restarts stack, trims Redis streams to 0, runs k6, exports Markdown + JSON to benchmarks/
./scripts/run_bench.sh --api 2 --workers 2 --mocks 4 --rps 2000 --duration 60s --mode open

# Closed-mode ramping-VU run (up to 1,000 VUs over 110s)
./scripts/run_bench.sh --api 2 --workers 2 --mocks 4 --mode closed

# Direct k6 invocation with custom mock count / latency / VU limits
k6 run -e MODE=open -e RATE=4000 -e DURATION=60s -e MOCK_COUNT=4 -e DELAY_MS=0 loadtest/loadtest_k6.js
```

---

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/tenants` | create a tenant (returns its signing secret) |
| `POST` | `/tenants/{id}/api-keys` | create an API key (shown once; stored as a SHA-256 hash) |
| `DELETE` | `/api-keys/{id}` | revoke a key (effective within ≤ 30 s) |
| `POST` | `/endpoints` | register a destination URL |
| `POST` | `/events` | submit an event (`202`; optional `idempotency_key`; `429` with `Retry-After` when over the limit) |
| `GET` | `/events/{id}/delivery_attempts` | delivery history for one event |
| `GET` | `/health/details` | Postgres, Redis, delivery worker, and retry loop status |
| `GET` | `/metrics` | Prometheus exposition endpoint (multi-process aggregated across API workers) |

Every HTTP response carries an `X-Trace-ID` header.

**Verifying a webhook (receiver side):** each request carries `X-Webhook-Signature: sha256=<hex>`, an HMAC-SHA256 of the exact raw request body bytes using the tenant's signing secret. Compare with a constant-time function such as `hmac.compare_digest`.

---

## Project structure

```
app/
├── main.py                              # FastAPI app, pure ASGI Trace + Prometheus middlewares, /metrics
├── core/
│   ├── dependencies.py                  # API-key auth, two-level tenant cache, rate limit + Retry-After
│   ├── metrics.py                       # Prometheus metrics for workers and Redis collector
│   ├── redis_client.py                  # async Redis pool (max_connections=300)
│   └── redis_scripts.py                 # token bucket + atomic ingest Lua script
├── routers/                             # tenants, generate_key, endpoints, events, attempts, observability
└── workers/
    ├── delivery_worker.py               # aiohttp delivery, dynamic endpoint cap, circuit breaker, retries/DLQ
    ├── event_sink_worker.py             # batched event persistence (Postgres)
    ├── result_sink_worker.py            # batched delivery attempt persistence (Postgres)
    ├── retry_runner.py                  # housekeeper: deferred mover, XAUTOCLAIM sweeper, MINID trimmer
    └── metrics_collector.py             # Redis XLEN, ZCARD, and XPENDING Prometheus exporter (:9101)
grafana/
├── provisioning/                        # auto-provisioned Prometheus datasource & dashboard provider
└── dashboards/mission-control.json      # Mission Control dashboard JSON
scripts/
├── run_bench.sh                         # parameterized stack launcher + stream trimmer + k6 runner
└── export_benchmark.py                  # Prometheus query_range + k6 summary exporter
benchmarks/                              # exported benchmark JSON artifacts
loadtest/                                # k6 script (open + closed + count) and mock destination server
alembic/                                 # database migrations
docs/scaling-journal.md                  # chronological log of every change, measurement, and decision
prometheus.yml                           # Prometheus scrape jobs
docker-compose.yml                       # Postgres, Redis, Prometheus, Grafana, node_exporter, redis_exporter
start_local.sh                           # parameterized local launcher (API_WORKERS, DELIVERY_WORKERS)
```

## Tech stack

Python 3.12 · FastAPI · uvicorn (`httptools`, `uvloop`) · `orjson` · `aiohttp` · asyncio · Redis 7 (Streams, Lua, Sorted Sets, `MULTI`/`EXEC`) · PostgreSQL 16 · SQLAlchemy 2 (async) · Alembic · Prometheus (`prometheus-client`, `node_exporter`, `redis_exporter`) · Grafana · `structlog` · `k6` · `py-spy` · Docker Compose
