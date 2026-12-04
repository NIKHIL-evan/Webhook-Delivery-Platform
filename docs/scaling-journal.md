# Scaling Journal: Webhook Delivery Platform

*My first backend project. I'm taking it from a working prototype toward 20,000 events/sec, one measured bottleneck at a time, and I'm writing down what I changed, why, and what it did, so I can defend every decision later.*

Last updated: 4 Dec 2026 · Now: **Round 3, 4 & 6 complete (Python single-machine ceiling measured at ~5,500 RPS)** → S4 (Go hot-path rewrite) next

---

## The system in one minute

1. A client sends `POST /events` to the **API** (FastAPI, configurable `API_WORKERS` uvicorn processes, `httptools` + `uvloop` + `orjson`, exposing `/metrics` via `PROMETHEUS_MULTIPROC_DIR`).
2. The API authenticates the key (L1/L2 cache), validates the endpoint (single-flight + negative cache), runs an atomic Lua script (token bucket + idempotency + `XADD` to `webhook_events`), and returns `202`.
3. **Delivery workers** (`DELIVERY_WORKERS`, each exposing `/metrics` on `9111+`) read `webhook_events` and `webhook_retry`, enforce a cluster-aware per-endpoint cap and local circuit breaker, sign the canonical payload (HMAC-SHA256), and POST concurrently over `aiohttp`.
4. **Retry runner** moves due retries from the `deferred` ZSET into `webhook_retry`, reclaims dead-worker pending messages via `XAUTOCLAIM`, and safely trims finished stream entries via `MINID`.
5. **Sink workers** batch events and delivery attempts (500 at a time) into **Postgres**.
6. **Observability stack**: Prometheus scrapes API, delivery workers, `metrics_collector` (`:9101`), `node_exporter` (`:9102`), and `redis_exporter` (`:9121`), feeding a provisioned Grafana **Mission Control** dashboard.

**Target:** 20,000 events/sec, accepted and delivered = **1.7 billion webhooks/day**.

---

## The foundation: scaling is arithmetic

**Cost per event × events per second = hardware.** One busy core = 1,000 ms of CPU per second.

- API CPU per request: 7,500 ms/s ÷ 2,634 req/s = **2.85 ms** → 20k needs 2.85 × 20,000 ÷ 1,000 = **~57 cores**. Every 1 ms saved = 20 cores. *(Rough htop estimate before Round 1. Round 2's exact ruler: 1.27 ms → **0.43 ms** = 8.6 cores of work, ~12 to buy.)*
- **Headroom:** never plan for 100% busy. Waiting grows like busy ÷ (1 − busy), so I size at ~70%: cores to buy = cores of work ÷ 0.7.
- **Little's Law:** in flight = rate × time each. Delivery at 20k with 200 ms endpoints needs 20,000 × 0.2 = **4,000 deliveries in flight**. I started with 6.
- **Throughput = the slowest stage.** A queue buffers bursts; it doesn't create capacity.

**Shortcuts I use:**

| What | Formula |
|---|---|
| Machine time per request | 1,000 ÷ RPS (ms) |
| Redis CPU per event (htop) | CPU % × 10 ÷ RPS (ms) |
| Redis CPU per event (exact) | (`INFO cpu` after − before) ÷ events |
| Redis ceiling | 1,000 ÷ Redis ms per event |
| Batched cost per event | trips per batch ÷ batch size |
| **API CPU per request (exact)** | (user Δ + sys Δ of all uvicorn processes) ÷ http_reqs |
| API cores at 20k | ms per request × 20 |
| Cores to buy | cores of work ÷ 0.7 |

---

## How I measure (rules learned the hard way)

| Test | Running | Proves |
|---|---|---|
| **A: correctness** | everything + mock destination, exactly 1,000 events | created = attempts = delivered = mock received = 1,000; pending = 0 |
| **B: ingestion (closed)** | API only (12 processes), k6 ramp to 1,000 VUs over 1m50s | **max** RPS, Redis CPU. Its latency is a queue my own clients build |
| **C: drain** | 6 workers + mock only, draining B's backlog | deliveries/sec |
| **D: cost (open)** *(Round 2)* | API only, k6 `MODE=open`, fixed 3,000 req/s for 60 s | **CPU per request**, honest p50/p95 below capacity |
| **E: full-pipeline ceiling (open)** *(Round 6)* | `./scripts/run_bench.sh` (`API + workers + sinks + retry + Redis + Postgres + Prometheus`), k6 `MODE=open` with Little's Law `maxVUs` | sustainable end-to-end RPS, queue stability (`redis_consumer_group_pending`), and which resource hits 100% first |

- **Plugged in, always.** On battery, the same code ran −10.5% RPS and every Redis command got 8–16% slower.
- **One change per measurement.** Otherwise the numbers can't say which change did what.
- **Measure parts alone.** The same workers drained 2,030/s with everything running, 2,700/s alone (+33%, no code change).
- **Clean state:** stop all processes, `XTRIM ... MAXLEN 0` (`approximate=False`!) on the streams, reset counters before every run.
- **If unchanged code got slower, suspect the environment first.**
- **Precise ruler:** `CONFIG RESETSTAT` + `INFO cpu` before/after + `INFO commandstats`. htop is too rough for small effects.
- *(Round 2)* **Compare costs at one fixed open rate** that every version handles comfortably, **in the same session**.
- *(Round 2)* **Explicit server flags** (`--http`, `--loop`), never `auto`.
- *(Round 2)* **Before-reading ≈ 6 s user CPU**, or something else is still running.
- *(Round 2)* **`git show --stat HEAD` after every commit.**
- *(Round 6)* **Keep loadgen and mocks off the SUT for absolute ceiling numbers.** On one machine, k6 + HMAC mocks steal CPU from the platform; and when restarting Uvicorn in automated scripts, always verify port `8000` is actually free so stale `multiprocessing.spawn` workers don't outlive `SIGTERM` and orphan `PROMETHEUS_MULTIPROC_DIR`.

My benchmark is stable: two identical runs came out **0.14%** apart, so changes above ~3% are real.

---

# Round 1: Redis cost per event

## Why Redis first

Redis runs one command at a time on **one core**, and everything talks to it. I counted every Redis round trip for one event:

| Part | Trips | Of which pure bookkeeping (metrics, heartbeat) |
|---|---|---|
| API | 8 | 3 |
| Delivery worker | 6 | 3 |
| Sinks (5 per batch ÷ 500) | 0.01 | 0 |
| **Total** | **~14** | **6 (43%)** |

At 20k events/sec that's **280,000 trips/sec**. Starting Redis cost: ~0.13 ms per event → a ceiling of **~7,700 events/sec**.

## Discovery: most of a trip's cost is the envelope

`redis-benchmark` (inside the container):

| | SET | INCR |
|---|---|---|
| 1 command per trip | 240k/s | 251k/s |
| 16 per trip (`-P 16`) | 2.16M/s | 2.72M/s |

    1 per trip:  1,000,000 µs ÷ 245,000   = 4.1 µs per command
    16 per trip: 1,000,000 µs ÷ 2,400,000 = 0.4 µs per command
    Envelope (receive, parse, reply) ≈ 3.7 µs ≈ 90% of a trip

**So the goal became: fewer trips, not just fewer commands.** Four tools: delete · move to memory · bundle · amortize.

## Discovery: my middlewares had measurable costs

Ingestion-only, 12 processes:

| Run | Removed | RPS | Machine ms/request |
|---|---|---|---|
| A | nothing | 2,615 | 0.382 |
| T | trace middleware | 3,167 | 0.316 |
| B | metrics middleware | 3,517 | 0.284 |
| C | both | 4,151 | 0.241 |

Solving the three equations: trace layer **0.043 ms**, metrics layer + Redis **0.075 ms**, stacking two layers **0.023 ms**. One Redis trip ≈ **0.01 ms** of API time. (The flat ~41 ms in `http_req_receiving` stayed in every run: not middleware. **Solved in Round 2, Task 6.**)

---

## Task 1: Metrics into process memory

**What changed:** every process counts in local dictionaries and flushes totals to Redis **once per second** in one pipeline, instead of 3 trips per event (API) and 2 per event (worker). *(Later superseded in Round 6 by Prometheus `/metrics` pull scraping—zero Redis writes for metrics.)*
**Why:** metrics were 5 of 14 trips, and none of them moved an event forward.
**Trade-off:** metrics can lag ~1 s, and a crash loses ≤ 1 s of counts. Fine: metrics are approximate and recomputable. Events never are.

| | Before | After |
|---|---|---|
| Ingest RPS | 2,615 | **3,628 (+39%)** |
| p95 | 436 ms | 347 ms |
| Redis per event | ~0.13 ms | 0.083 ms (−36%) |
| Trips per event | 14 | 9 |

**Proof:** removing the route's last metrics trip saved 0.009 ms; the model predicted 0.01 ms. API trips −37.5% → Redis CPU −36%. Test A: 1,000 / 1,000 / 1,000, mock 1,000.
**Learned:** a file is a recipe, not a cook (every process starts its own flusher); `create_task`, not `await`; keep a reference to tasks; no `await` inside the swap; `ruff --select F` catches undefined names in a second; **done means it ran**.

## Task 2: Last-used gate + heartbeat into memory

**What changed:** "has it been 15 min since `last_used_at` was written?" is answered by a local `TTLCache` instead of a Redis `SET NX`. The worker heartbeat is sent every 5 s instead of every event, and moved inside `try`.
**Why:** 99.97% of last-used checks returned "not yet" (1.1 useful writes/s out of 3,628 checks/s). The heartbeat fired 450×/s per worker for a health check that needs one per 30 s. And a Redis blip during the heartbeat crashed the worker for good.
**Trade-off:** the gate is per process, so up to ~13 Postgres writes/s instead of ~1. Harmless: the write is idempotent ("last used ≈ now").

| | Before | After |
|---|---|---|
| Ingest RPS | 3,628 | **3,846 (+6%)** |
| p95 | 347 ms | 323 ms |
| Drain | ~2,700/s | **~2,880/s (+~8%)** |
| Trips per event | 9 | 7 |

**Proof:** 0.016 ms saved per request = one Redis trip (0.01) + one `create_task` (~0.005). Health `up`; heartbeat changes every ~6 s (5 s rounded up to the 2 s read block); `last_used_at` written once per key.

## Task 3: One Lua script for rate limit + idempotency + enqueue

**What changed:** three separate trips (rate limit, `SET NX` idempotency, `XADD`) became **one Lua script**: rate limit → read the idempotency key → `XADD` → store the key. The `/events` route uses a new `authenticate_tenant` dependency; other routes keep `get_current_tenant` (auth + rate limit, same shared Redis counter).
**Why:** (1) two trips saved; (2) **a real bug**: if `SET NX` succeeded and `XADD` failed, every retry for 24 h got "already queued" and the event was silently lost.
**Key decision, Order B:** Lua gives isolation, not rollback, so command order decides how a failure looks. Storing the key *after* `XADD` means a mid-script failure causes a **duplicate**, never a **loss**: at-least-once delivery.

| | Before | After |
|---|---|---|
| Ingest RPS | 3,846 | **4,405 (+14.5%)** |
| p95 | 323 ms | 293 ms |
| Route time (light load) | 1.27 ms | 1.01 ms |
| Trips per event | 7 | 5 |

**Proof:** `commandstats` showed exactly one `INCR`, `GET`, `XADD`, `SET` per script call. A duplicate returned the same `event_id`; the 4th request in a window of 3 got `429`; Test A passed.
**Discovery:** Lua isn't free. `EVALSHA` 39.4 µs − inner commands 16.0 µs = **~23 µs of Lua overhead.** Redis CPU per event was roughly break-even (2 envelopes saved ≈ heavier script). The win was API speed and correctness.

| Command | µs per call |
|---|---|
| GET | 2.3 |
| INCR | 3.5 |
| SET | 3.7 |
| XADD | 6.4 |
| Ingest script | 39.4 |

## Task 4: Worker result + ACK in one transaction

**What changed:** the result `XADD` and the `XACK` go together as `MULTI`/`EXEC` (`pipeline(transaction=True)`), in one trip.
**Why:** between two trips, a crash could record a result without ACKing (duplicate delivery + second result) or ACK without a result. With `EXEC` last in the bundle, Redis runs **both or neither**.
**Why not Lua:** no decision is needed between the two commands, and Lua costs ~23 µs extra. Rule: **decision needed → Lua; always together → transaction.**

| | Before | After |
|---|---|---|
| Drain | ~2,880/s | **~3,055/s (+6%)** |
| Time per delivery (6 ÷ rate) | 2.08 ms | 1.96 ms |
| Trips per event | 5 | 4 |

**Proof:** Test A passed (and again with 2,000 events). Unchanged parts slowed 4–14× in one run → the battery, not the code.
**Gap I can't close:** POST succeeds, worker dies before recording → redelivery. The customer's server is outside Redis, so this needs the **receiver** to deduplicate. It's why webhooks are at-least-once.

## Task 5: Two-level tenant cache + revocation fix

**What changed:** tenant lookup goes **L1** (each process's memory, 30 s) → **L2** (Redis, 5 min) → Postgres. Revoking a key now pops this process's L1 and `DEL`s L2, after the revocation is committed.
**Why:** (1) the tenant `GET` was 1 of the API's 2 trips; (2) **security bug:** a revoked (likely leaked) key kept working for up to 5 min.
**Decision (option C over A and B):** it meets the hard constraint (revocation bounded), removes ~25% of Redis trips at 20k, follows a proven pattern, and is easy to reverse. Bounded revocation delays are common (JWTs live minutes). **Revisit** if instant revocation becomes a requirement.

| | Before | After (plugged in) |
|---|---|---|
| Ingest RPS | 4,405 | **4,894 (+11%)\*** |
| p95 | 293 ms | 267 ms |
| Tenant lookups reaching Redis | every request | **0.5%** (2,700 of 535,993) |
| Redis CPU per event (exact) | — | **50 µs** → ceiling **~20,000 events/s** |
| Trips per event | 4 | ~3 |

\* The Task 3 run may also have been partly throttled. Task 7 re-measures every version back to back.

**Proof:** `cmdstat_get` ≈ 1 per event (only the idempotency check left). After revoking: `401` on every request from +32 s on. Redis CPU: 26.78 s ÷ 535,993 events; ~59% is command execution, ~41% networking and housekeeping.
**Discovery:** k6 VUs reuse one connection, so each key lives in one process's L1 (**connection affinity**). Even fewer misses than predicted.

---

## Task 6: Safe stream trimming

**What changed:** a third loop in the retry runner trims both streams every 10 s with `XTRIM MINID ~`, up to the point **every consumer group has finished**.
**Why:** ACK marks an entry done but never deletes it. At ~500 B per event, 20k/s = **~10 MB/s ≈ 860 GB/day** of RAM. When Redis fills up, `XADD` fails and ingestion stops.
**The trap I avoided:** `MAXLEN 100000` would delete unread events whenever the backlog is bigger than that (Test B alone leaves ~480,000). An entry is safe to delete only when **both** groups on `webhook_events` (delivery + sink) are done with it.
**How the safe point works:** per group, the oldest pending ID (or `last-delivered-id` if nothing is pending); the **lowest** across groups wins. A missing group, or one at `0-0`, means trim nothing. Stream IDs (`<ms since 1970>-<counter>`) are compared as numbers, not text.

| Test | Result |
|---|---|
| 20,000-event burst, everything running | length 10,203 → 204 → **6**, then stable |
| Delivery workers off, 5,000 events, several trim cycles | **nothing trimmed**; workers back → mock received **5,000/5,000**, length → 1 |

**Leftover entries are expected:** `~` only deletes whole internal chunks (~100 entries), and `MINID` keeps the safe-point entry itself.
**Safe-direction failure:** an entry stuck in a pending list forever (bug #5) freezes the safe point, so memory grows but nothing is lost.

---

## Round 1 final result: same-session A/B

`baseline` git tag vs final code, back to back, plugged in, same k6 test, measured with `INFO cpu` + `commandstats`. Only the code differs.

**Ingestion (API only, 12 processes)**

| | Baseline | Final | Change |
|---|---|---|---|
| **Throughput** | 2,790 req/s | **4,868 req/s** | **+74%** |
| Median latency | 190 ms | 106 ms | −44% |
| p95 latency | 434 ms | 267 ms | −38% |
| Machine time per request | 0.358 ms | 0.205 ms | −43% |
| **Redis CPU per event** | **120 µs** | **50 µs** | **−58%** |
| Redis ingestion ceiling (1 core) | ~8,300/s | **~20,000/s** | 2.4× |
| Redis busy during the run | 33% | 24% | less busy while serving 74% more |
| API Redis commands per event | 10 (8 trips) | **~1.02** | −90% |

    Baseline: (22.138 − 2.015) + (21.092 − 4.550) = 36.67 s ÷ 304,647 events = 120.4 µs
    Final:    (40.319 − 30.973) + (47.717 − 30.363) = 26.70 s ÷ 533,371 events = 50.1 µs

Baseline commands per event, from `commandstats`: `INCRBY` 3 (redis-py's `incr()` sends `INCRBY`) · `INCRBYFLOAT` 2 · `SET` 2 · `GET` 1 · `EVAL` 1 · `XADD` 1. Final: **one `EVALSHA`**; the tenant `GET` ran 2,700 times in 533,371 requests.

**Delivery (6 workers + local mock)**

| | Baseline | Final | Change |
|---|---|---|---|
| Drain | ~2,416/s | **~2,874/s** | **+19%** |
| Time per delivery (6 ÷ rate) | 2.48 ms | 2.09 ms | −16% |
| Worker Redis trips per event | 6 | **2** | −67% |

**Round 1 in one table**

| | Start | End |
|---|---|---|
| Redis trips per event (whole system) | 14 | **~3** |
| Trips/sec needed at 20k | 280,000 | **~60,000** |
| Ingestion throughput | 2,790/s | **4,868/s** |
| Redis CPU per event | 120 µs | **50 µs** |
| Stream memory | grows forever | **bounded by the slowest consumer** |
| Correctness bugs fixed | | lost event on failed enqueue · worker killed by a Redis blip · revoked key alive 5 min · unbounded stream memory |

**Honest scope:** 50 µs is the **API side only**. Workers add `XREADGROUP` + the transaction per event, so the full pipeline's Redis ceiling is lower than 20,000/s.

### Bonus: my interview and resume line

> Raised ingestion throughput 74% (2,790 → 4,868 req/s) and cut Redis CPU per event 58% (120 → 50 µs) by reducing Redis round trips per event from 14 to 3: in-process metrics, an atomic Lua ingest script, `MULTI`/`EXEC` result + ACK, and a two-level cache. Measured same-session A/B on a 16-thread laptop. Fixed four correctness bugs, including a race that silently lost events.

**If they ask "how did you find it?":** "I counted every Redis round trip per event (14), then used `redis-benchmark` to show that ~90% of a trip's cost is the envelope, not the command. So I optimized for fewer trips. `commandstats` later showed Lua has ~23 µs of overhead per call, so I only used Lua where a decision was needed, and `MULTI`/`EXEC` where commands just had to happen together."

---

# Round 2: API CPU per request

## Why the API next

After Round 1, all 12 API processes sat at ~100% CPU while Redis idled at ~25%. **The API was the bottleneck.** The number that decides machines is **CPU per request**, so that's what this round measures and cuts.

**New ruler:** `apicpu2`, which sums user + sys CPU of the uvicorn supervisor and its workers from `/proc/<pid>/stat` (fields 14 + 15, in ticks of 1/100 s), read before and after a k6 run.

    CPU per request = (user Δ + sys Δ) ÷ http_reqs

**Rules learned this round:**
- **Same window on top and bottom.** An htop glance divided a peak CPU by an average RPS and came out ~30% too high (2.3 vs 1.78 ms).
- **Compare costs at a fixed open rate, never at whatever a closed test reaches.** A faster server makes the closed test crowd the laptop, and each CPU-ms does less work: the *same code* measured 0.91 ms closed and 0.64 ms open.
- **Same session or it doesn't count.** I once compared Granian against a 3-hour-old uvicorn run on different code and overstated the gap 4× (+56% instead of +14%).
- **Explicit server flags.** `--http auto` / `--loop auto` silently pick httptools/uvloop once installed. My first ladder "baseline" was already tuned, and steps 4–5 showed nothing.
- **Sanity-check the "before" reading** (~6 s user). One run started at 24.9 s: the full stack was still running, and the result (2.18 ms, 5× too high) was garbage.
- **`git show --stat HEAD` after every commit.** Task 4's commit silently never happened; I measured old code for a whole evening.

---

## Task 1: Profile with py-spy

**Baseline:** 959.5 CPU s ÷ 539,770 requests = **1.78 ms/request** (old load test) → 1.70 ms after Task 2.
**Profile:** `py-spy record --subprocesses`, 30 s on the plateau, **35,628 samples** across 12 workers (99% busy). I parsed the SVG with a script instead of hovering box by box.

| Cost (at 1.70–1.78 ms) | ms/request | Cores at 20k |
|---|---|---|
| `BaseHTTPMiddleware` machinery | ~0.40 | ~8 |
| redis-py client code | ~0.18 | ~3.7 |
| h11 parsing | ~0.09 | ~1.8 |
| `get_db` session per request | ~0.08 | ~1.5 |
| uvicorn access log | ~0.07 | ~1.4 |

**Lessons:** a wrapper's box is not its cost (measure wrappers by removing them) · boxes under a box are parts of it, not extra · divide by the worker's own total, not 1/12 · ~12% of samples were idle helper threads, not real CPU.
**Two rulers agreed on the middleware:** Round 1's removal test converted to CPU (~0.37 ms) and the flame graph (~0.40 ms).

## Task 2: Fix the load test

**What changed:** one tenant/key/endpoint created once in k6 `setup()` (setup requests 3,000 → **3**, no DB growth per run), plus `MODE=open` (`constant-arrival-rate`).
**Why:** the old test measured 1,000 tenant setups inside the stopwatch, and a closed model hides overload (clients slow down when the server does).

| | Closed (1,000 VUs) | Open @ 3,000/s |
|---|---|---|
| p50 / p95 | 99 / 257 ms | **1.6 / 4.9 ms** |
| Requests in flight | ~1,000 | ~7 |

Same server, same code: **closed = how much it can take, open = how it feels.** Closed latency is mostly a queue my own VUs built (Little's Law: ~600 VUs ÷ 5,032/s ≈ 119 ms ✓).

## Task 3: Pure ASGI trace middleware

**What changed:** `TraceMiddleware` rewritten as a raw ASGI class that wraps `send` in a closure and adds `x-trace-id` on `http.response.start`. Same behaviour (contextvar, header, trace ID to Postgres).
**Why:** `BaseHTTPMiddleware` runs the app in a separate task, pipes the response through a memory stream, and spawns tasks to watch for disconnects while reading the body, just to add one header.
**Trade-off:** lower-level code; no automatic disconnect detection (tiny JSON bodies don't need it).

| | Before | After |
|---|---|---|
| CPU/request (closed) | 1.70 ms | **1.32 ms (−0.38)** |
| Closed RPS | 5,032 | 6,202 |
| Open @ 3k p95 | 4.9 ms | **2.07 ms** |

**Prediction 0.37–0.40 ms, measured 0.38.** Three rulers agreed. p95 fell 58% while CPU fell 22%: cheaper requests also shorten the queue.

## Task 3b: Three config wins

| Change | Measured | My prediction | Why the gap |
|---|---|---|---|
| `--no-access-log` | 1.30 → 1.09 ms (same-session A/B) | 0.065 ms | ~93% was Python (user), not kernel. My "terminal write" hypothesis was wrong. Likely indirect: the terminal process drawing 7k lines/s crowding the machine (unproven) |
| `--http httptools` | 1.09 → 0.91 ms | ~0.09 ms | `parse_bench.py`: h11 **73.0 µs** vs httptools **2.74 µs** (26.7×) in isolation. h11 builds Python event objects and a state machine per request |
| `--loop uvloop` | 0.637 → 0.601 ms (open @ 5k, −6%) | — | The loop is a small slice of each request, and Tasks/Futures were already C (Amdahl's law) |

**Learned:** profilers show direct cost; removal tests show total cost. Every Python object costs twice (create + clean up). Compiled code helps only where the replaced part is both big and pure Python.

## Task 6: The flat ~41 ms (solved)

**Root cause:** uvicorn writes headers and body in two writes. With Nagle on, the kernel **held the body** until the headers were ACKed, and k6's kernel **delayed the ACK ~40 ms**. Zero CPU, pure timer.
**Why asyncio didn't fix it:** asyncio sets `TCP_NODELAY` only if `sock.proto == IPPROTO_TCP`; uvicorn creates its socket with `socket.socket(family=family)` (`config.py:600`), so `proto = 0` and the check fails silently. **uvloop sets `TCP_NODELAY` unconditionally.**

| Clue | Explanation |
|---|---|
| ~40 ms at any load, in `receiving` only | Linux delayed-ACK timer; headers arrive, body held |
| Closed only; gone in open @ 200/s | Idle connections get quick-ACK mode |
| Gone with uvloop | `TCP_NODELAY` |

**Effect:** closed RPS 7,585 → **10,127** with no CPU change (round trip 79 → 59 ms). It was a real bug, not a test artifact: any client reusing a busy connection paid +40 ms per request.

## Task 4: Endpoint cache

**What changed:** no `Depends(get_db)` on `/events`; **single-flight** (`_inflight` dict of Tasks, entry removed by a done-callback, `asyncio.shield` so one disconnect can't cancel the shared lookup); **negative cache** (separate `TTLCache`, 60 s, so bad IDs can't evict real endpoints); **misses are rate-limited** before the query; cache stores a tiny `(id, url)` NamedTuple.
**Why:** a session was built on every request; the lock dict grew forever; repeated bad IDs always hit Postgres; `/events` 404s weren't rate-limited at all.
**Race safety:** no `await` between "check `_inflight`" and "insert". My first version had the rate limit in that gap: the test showed 100 rate-limit calls for 100 requests. Moving it inside the Task made it 1.

| | Before | After |
|---|---|---|
| CPU/request (open @ 5k, same session) | 0.590 ms | **0.437 ms (−26%)** |
| Closed RPS | 10,127 | **13,606** |
| 100 concurrent misses, same key | — | 1 query, 1 rate-limit check |

**Prediction 0.03 ms, measured 0.15 ms (5×).** Removing a whole `yield` dependency removes FastAPI's exit-stack machinery and SQLAlchemy object access too, which the flame graph spread across other boxes.

## Task 5: Token bucket rate limiter

**What changed:** fixed-window `INCR` replaced by a **token bucket** in one shared Lua function (`take_token`), used by the ingest script and `_apply_rate_limit`. Capacity = `rate_limit`, refill = `rate_limit` per 60 s, **lazy refill** (store only `tokens` + `ts`), **Redis's `TIME`** as the one clock, `PEXPIRE` one window (a missing bucket = full), new key `rl:<tenant>` (old keys were plain counters → `WRONGTYPE`), 429s carry `Retry-After`.
**Why:** fixed window allows **2× the limit** at a window edge, locks a bursty tenant out for up to 59 s, and existed in two copies sharing one key.

| | Fixed window | Token bucket |
|---|---|---|
| Worst burst | 2 × limit | capacity |
| After a burst | blocked ~59 s | 1 token per 60/limit s |
| Redis µs per ingest call (same session) | 20.00 | **20.49 (+0.5)** |
| API CPU/request | 0.447 | 0.427 (noise) |

**Verified on Redis 7:** 5/min → 5 allowed, then `wait ≈ 11,976 ms`; ingest: queued → duplicate → limited.

## Granian: tested and rejected

Claim: 3–4× more RPS. Same code, same session:

| | uvicorn (tuned) | Granian |
|---|---|---|
| CPU/request (open @ 5k) | **0.447 ms** | 0.501 ms (+12%) |
| p95 (open @ 5k) | 1.76 ms | **1.38 ms** |
| Closed throughput | 13,606/s | ≈13,490/s over the load window (k6 reported 11,409/s including 20 s of waiting) |
| Hung requests | **0** | **31 and 35** (2 of 2 runs, during the ramp to 1,000 connections, 60 s timeouts) |

The 3–4× numbers come from hello-world apps against untuned uvicorn. In my app the server was already a small, C-accelerated slice (Amdahl). **Stayed on uvicorn.**

---

## Round 2 final result: one ruler, one session

**The ladder:** open model @ **3,000/s** (every version stays well below saturation), `git checkout <commit> -- app/` per step, explicit flags. 0 failed, 0 dropped.

| # | Step | CPU/request | Saved | p50 / p95 |
|---|---|---|---|---|
| 1 | Baseline (h11, asyncio) | **1.268 ms** | — | 1.57 / 4.57 ms |
| 2 | Pure ASGI middleware | 0.864 | −0.404 | 1.04 / 2.00 |
| 3 | No access log | 0.747 | −0.117 | 0.92 / 1.84 |
| 4 | httptools | 0.621 | −0.126 | 0.78 / 1.58 |
| 5 | uvloop | 0.575 | −0.046 | 0.74 / 1.52 |
| 6 | Endpoint cache | 0.436 | −0.139 | 0.65 / 1.26 |
| 7 | Token bucket | **0.428 ms** | ≈ 0 | 0.65 / 1.31 |

    Step 1: (219.60 − 6.32) + (15.41 − 0.52) = 228.17 s ÷ 180,004 = 1.268 ms

**Max throughput (closed, same evening):**

| | Baseline | Final | Change |
|---|---|---|---|
| Throughput | 5,082/s | **13,508/s** | **2.66×** |
| p50 / p95 | 92.7 / 259 ms | 26.8 / 128.5 ms | |
| `receiving` med | 40.9 ms (Nagle) | 0.02 ms | |
| CPU/request (loaded laptop) | 1.68 ms | 0.73 ms | |

The closed baseline (1.68 ms) matches Round 2's first measurement (1.70 ms) days earlier: the ruler is consistent.

**Round 2 in one table**

| | Start | End |
|---|---|---|
| **CPU per request** (open @ 3k) | 1.27 ms | **0.43 ms (3.0× cheaper)** |
| API cores at 20k: work / to buy (÷ 0.7) | 25.4 / ~36 | **8.6 / ~12** |
| Max throughput, one laptop | 5,082/s | **13,508/s** |
| p95 @ 3k/s | 4.57 ms | **1.31 ms** |
| Correctness fixes | | 40 ms TCP stall · unbounded endpoint locks · 404s not rate-limited · 2× rate-limit bursts · 59 s lockouts |

**Where the savings came from:** middleware 48% · endpoint cache 17% · httptools 15% · access log 14% · uvloop 5%. **~80% was design and config, ~20% compiled code.**

### My wrong predictions (and what the data taught me)

| Predicted | Measured | Lesson |
|---|---|---|
| Access log 0.065 ms | 0.21 ms | Removal tests catch indirect cost |
| …because of the kernel | 93% was Python | Split user vs sys before explaining |
| h11 ~0.09 ms | 0.18 ms | Object-heavy code costs more than its box |
| Task 4 ~0.03 ms | 0.15 ms | Removing a layer removes its machinery too |
| 41 ms would show at open 200/s | absent | Quick-ACK on idle connections. The failed prediction was the clue |
| Granian +56% CPU | +14% / +12% | Same-session or it doesn't count |
| uvloop "costs more" (closed) | −6% (open) | A crowded laptop inflates CPU per request |

### Bonus: my interview and resume line

> Profiled a FastAPI ingestion API under load with py-spy and cut CPU per request **66% (1.27 → 0.43 ms)**, raising single-machine throughput **2.66× (5,082 → 13,508 req/s)**: replaced `BaseHTTPMiddleware` with pure ASGI, removed a per-request DB session (single-flight + negative caching), moved HTTP parsing and the event loop to C, and found a 40 ms Nagle/delayed-ACK stall. Measured as a step-by-step ladder at a fixed 3,000 req/s. Projected API capacity at 20k events/s fell from ~36 to ~12 cores.

---

# Round 3: Delivery concurrency, backpressure, and tenant isolation

## Why delivery next

After Round 2, the API could ingest 13,500+ req/s on 12 cores, while delivery workers processed **one request at a time** (6 workers = 6 requests in flight). By Little's Law, with 200 ms customer endpoints, 6 in flight caps total delivery at **30 events/sec**—leaving 99.8% of the API's capacity trapped in `webhook_events`.

---

## Task 1: `aiohttp` concurrency pool + just-in-time backpressure (`bd8aa50`, `296793b`)

**What changed:**
- Replaced the single-request / static-queue worker with an `aiohttp.ClientSession` pool (`CONCURRENCY_POOL_SIZE = 1000`, `keepalive_timeout = 30`, `total = 10s`, `connect = 2s`) running on `uvloop`.
- Replaced pre-buffering with an `inflight: set[asyncio.Task]` tracked via `task_done_callback`. Each loop tick computes `free_slots = CONCURRENCY_POOL_SIZE - len(inflight)` and fetches `min(free_slots, REDIS_BATCH_SIZE)` (`1000`) from `webhook_events` and `webhook_retry`.
- Offloaded result persistence from `process_message` into an in-memory `results_queue` drained by `results_batcher_loop` (`RESULTS_BATCH_SIZE = 500`), flushing `XADD webhook_results` + `XACK` in one `MULTI`/`EXEC` pipeline.
- Added startup **ghost recovery**: each worker starts reading from `current_read_id = "0"` to replay any un-ACKed messages left in its own PEL after a crash before flipping to `">"`.
- Added graceful `CancelledError` shutdown: waits up to `15s` for `inflight` tasks and drains `results_queue.join()` before cancelling `batcher_task`.

**Why:**
- Fetching only `free_slots` keeps un-ACKed work inside Redis (where `XAUTOCLAIM` can recover it) instead of hoarding thousands of messages in local worker RAM.
- `aiohttp` + persistent keep-alive connections lets each worker hold up to 1,000 concurrent outbound deliveries without paying a TCP handshake per webhook.
- Batching up to 500 results per `MULTI`/`EXEC` pipeline cuts per-event Redis round trips on the worker side even further.

**Trade-off:** up to 500 completed delivery results sit in `results_queue` briefly before `XACK`; a hard `SIGKILL` could re-deliver those in-memory results (at-least-once safe).

---

## Task 2: Cluster-aware dynamic per-endpoint cap (`0940970`, `0925a2f`)

**What changed:**
- Added `endpoint_counts` tracking in each worker and a global cap `GLOBAL_ENDPOINT_CAP = 1000`.
- Inside the 5s heartbeat (`HEARTBEAT_INTERVAL_S = 5`), each worker registers in Redis ZSET `cluster:active_workers`, prunes workers silent for `> 15s`, reads `active_worker_count = zcard(...)`, and computes `local_endpoint_cap = max(1, GLOBAL_ENDPOINT_CAP // active_worker_count)`.
- **The bouncer:** if `endpoint_counts[endpoint_id] >= local_endpoint_cap`, the worker defers the message to the `deferred` ZSET (`5–6s` jittered delay) and `XACK`s the original stream entry instead of filling its `CONCURRENCY_POOL_SIZE` slots.

**Why:**
- **Noisy Neighbor protection:** without a per-endpoint limit, one slow/stalled customer endpoint absorbing a 10,000-event burst would fill all 1,000 in-flight slots of every worker, starving healthy tenants' deliveries.
- **No accidental DDoS on scale-up:** a static per-worker cap of 1,000 turns into 6,000 concurrent connections when running 6 workers. Dividing `GLOBAL_ENDPOINT_CAP` by active cluster size keeps aggregate downstream pressure bounded at ~1,000 regardless of worker count.

**Trade-off:** deferring hot bursts costs an extra `ZADD deferred` + `XACK` transaction, and a newly started/stopped worker takes up to ~5–15s to update `local_endpoint_cap` across peers.

---

# Round 4: Failure handling (retries, circuit breakers, DLQ, status routing)

## Task 1: Redis-native exponential backoff + Dead-Letter Queue (`53aba07`)

**What changed:**
- Removed Postgres polling from `retry_runner.py` in favor of a Redis-native retry pipeline.
- On delivery failure (`attempt_count < MAX_ATTEMPTS`, `MAX_ATTEMPTS = 5`), `process_message` computes `retry_delay_ms = BASE_BACKOFF_MS * (2 ** (attempt_count - 1)) + random(0..1000)` (`5s, 10s, 20s, 40s + jitter`) and increments `fields["attempt_count"]`.
- `results_batcher_loop` parks retryable failures in the `deferred` ZSET (`score = now_ms + retry_delay_ms`) inside the same `MULTI`/`EXEC` batch.
- `retry_runner.py`'s `LUA_MOVER_SCRIPT` polls `deferred` every `0.1s` (`ZRANGEBYSCORE ... LIMIT 0 500`) and atomically moves due items to `webhook_retry` (`XADD` + `ZREM`).
- Once `attempt_count >= MAX_ATTEMPTS`, `results_batcher_loop` pushes the event to `webhook_dlq` with `final_failure_reason`.

**Why:** zero Postgres load on the retry path, atomic ZSET→Stream promotion in Redis using Redis's `TIME`, and bounded retry amplification via jittered exponential backoff.

## Task 2: Local memory circuit breaker (`a7b2085`)

**What changed:**
- Added `local_circuit_breakers: dict[str, float]` (`CIRCUIT_BREAKER_PENALTY_S = 30`).
- Any `>= 500` response or `(TimeoutError, aiohttp.ClientError)` opens the endpoint's breaker for 30s. While open, deliveries to that endpoint skip the HTTP call and immediately fail as `503` (`status="breaker_open"`), entering normal backoff/DLQ.

**Why:** fast-fails known-dead endpoints in microseconds instead of tying up `aiohttp` slots for 2s–10s timeouts on every retry.
**Trade-off:** breaker state is per-worker memory (zero Redis overhead on the hot path); each worker learns independently when an endpoint goes down.

## Task 3: HTTP status routing (`2fd1f15`)

**What changed:**
- **`4xx` (excluding `429`):** forces `attempt_count = MAX_ATTEMPTS` so permanent client/config failures (`400`, `401`, `403`, `404`) fast-fail directly to `webhook_dlq` (`fatal_4xx_fast_fail`) without wasting 4 retries.
- **`429 Too Many Requests`:** parses `Retry-After` (seconds → ms) and overrides the default exponential delay with the receiver's requested cooldown.

---

# Round 6: Observability, hot-path cleanup, and full-pipeline benchmarks

*(Moved ahead of Round 5 so every full-pipeline test has live per-component visibility instead of guessing.)*

## Task 1: Pull-model Prometheus + Grafana Mission Control (`8a89abf`, `64d9d48`)

**What changed:**
- **API `/metrics` (`app/main.py`):** added pure ASGI `PrometheusMiddleware` recording `http_requests_total` and `http_request_duration_seconds` (route-template `path` labels to bound cardinality; `/metrics` excluded), aggregated across Uvicorn workers via `PROMETHEUS_MULTIPROC_DIR` (`MultiProcessCollector` + `mark_process_dead`).
- **Worker & collector `/metrics`:** instrumented `delivery_worker.py` (`METRICS_PORT=9111..9116`) with `webhook_deliveries_total`, `webhook_delivery_duration_seconds`, `webhook_dlq_total`, `worker_in_flight_requests`, `worker_results_queue_depth`, and `worker_open_circuit_breakers`. Added `app/workers/metrics_collector.py` (`:9101`) polling `XLEN`, `ZCARD deferred`, and `XPENDING` (`redis_consumer_group_pending{stream, group}`) every 5s.
- **Infra & Grafana as code:** added `node_exporter` (`:9102`, `network_mode: host` for real host sockets/FDs), `oliver006/redis_exporter` (`:9121`), `prometheus.yml`, and auto-provisioned Grafana (`:3000`, `grafana/provisioning/` + `grafana/dashboards/mission-control.json`).
- **Removed legacy `metrics:*` Redis writes:** deleted `GET /metrics/summary`, `flush_forever()` 1s Redis pipelines (`main.py`, `delivery_worker.py`, `events.py`), and `event_sink_worker.py`'s per-batch `INCR` pipelines.

**Why:** even 1s batched `flush_forever()` flushes + `event_sink_worker` pipelines burned Redis's single core for coarse, destructively-reset averages. Moving to Prometheus pull scraping takes metric traffic off Redis completely and gives per-status rates, p50/p95/p99 histograms, Redis single-core CPU, and host CPU/RAM/TCP socket visibility side by side.

## Task 2: Remove `asyncio.to_thread` and triple JSON round-trips (`64d9d48`)

**What changed:**
- **[events.py](file:///home/nikhilyadav/projects/Webhook-Delivery-Platform/app/routers/events.py):** serialized `body.payload` once at ingest using `orjson.dumps(body.payload, option=orjson.OPT_SORT_KEYS).decode("utf-8")`, and replaced `JSONResponse` with `Response(content=orjson.dumps(...), media_type="application/json", status_code=202)`.
- **[delivery_worker.py](file:///home/nikhilyadav/projects/Webhook-Delivery-Platform/app/workers/delivery_worker.py):** removed `orjson.loads(fields["payload"])` and `await asyncio.to_thread(prepare_payload_and_signature, ...)`, replacing them with inline `sign_payload(fields["payload"].encode("utf-8"), secret_key)`.
- **[event_sink_worker.py](file:///home/nikhilyadav/projects/Webhook-Delivery-Platform/app/workers/event_sink_worker.py):** switched `json.loads` to `orjson.loads`.

**Why:** `orjson` + `hmac` on ~100-byte payloads takes ~3–5 µs in C, but `asyncio.to_thread` pushed every webhook through Python's 12-thread `ThreadPoolExecutor` queue, adding mutexes, `eventfd` loop wakeups, and GIL contention—on top of parsing and re-dumping the JSON payload three times (`json.dumps` → `orjson.loads` → `orjson.dumps`).

## Task 3: Automated benchmark harness & full-pipeline measurements (`64d9d48`)

**What changed:** parameterized `start_local.sh` (`API_WORKERS`, `DELIVERY_WORKERS`), scaled `loadtest_k6.js` (`MOCK_COUNT=4` across `:9000–9003`, `discardResponseBodies: true`, Little's Law `maxVUs`), and built `scripts/run_bench.sh` + `scripts/export_benchmark.py` (exact `XTRIM ... approximate=False`, automated Prometheus + k6 JSON/Markdown reports in `benchmarks/`).

**Observed full-pipeline measurements (60s open model):**

1. **Pre-`64d9d48` baseline (`orjson` / inline HMAC not yet applied):**

   - **16-thread laptop (`api=6, workers=6, mocks=4`, co-located):**

| Target RPS | k6 Actual RPS | Dropped / Failed | API `202` Max | Delivery `2xx` Max | Redis CPU Max (ops/s) | Host CPU Max | Artifact |
|---|---|---|---|---|---|---|---|
| 4,000 | **3,990.4/s** | 0 / 0 | 4,009.6/s | 4,008.9/s | 46.77% (51,331/s) | 93.00% | [run_20261201_075001.json](file:///home/nikhilyadav/projects/Webhook-Delivery-Platform/benchmarks/run_20261201_075001.json) |
| 6,500 | 3,554.8/s | 86,004 / 363 | **6,473.5/s** | **6,239.2/s** | 47.51% (64,279/s) | **96.91%** | [run_20261201_075153.json](file:///home/nikhilyadav/projects/Webhook-Delivery-Platform/benchmarks/run_20261201_075153.json) |

   - **Hetzner 8 dedicated vCPUs (isolated 2-vCPU loadgen VPS, pre-`64d9d48`):**

| Config (Target) | Sustained / Peak API RPS | k6 p95 Latency | Delivery p50 / p95 | Peak Host CPU | Redis CPU |
|---|---|---|---|---|---|
| `api=6, workers=6` (6,500) | 3,465 / 3,711 req/s | 2,291 ms | 24.8 / 266 ms | **99.88%** | 39.22% |
| `api=4, workers=4` (4,000) | 3,487 / 3,600 req/s | **579 ms (−75%)** | 263 / 787 ms | **95.98%** | 38.65% |

2. **Post-`64d9d48` A/B & full 16-thread ceiling ladder (`orjson` + inline `sign_payload`, 60s open model):**

   - **Same-hardware A/B at 4,000 RPS (`api=6, workers=6, mocks=4`):**

| Metric | Before (`Dec 1`) | After (`Dec 4`) | Delta |
|---|---|---|---|
| k6 Actual RPS | 3,990.44/s | 3,991.17/s | Same (`0` drops, `0` errors) |
| k6 Latency `avg / p95 / p99` | 21.43 / 101.54 / 163.67 ms | **16.75 / 82.59 / 156.05 ms** | **−21.8% avg / −18.7% p95** |
| API Prom `p95` (avg / max) | 38.51 / 75.28 ms | **29.37 / 61.41 ms** | **−23.7% avg / −18.4% max** |
| Delivery `p95` (avg / max) | 11.18 / 19.58 ms | **10.25 / 16.14 ms** | **−8.3% avg / −17.6% max** |
| Worker In-Flight (avg / max) | 12.07 / 35 | **9.33 / 24** | **−23% avg / −31% max** |
| Host CPU (avg / max) | 70.58% / 93.00% | **68.14% / 90.96%** | **−2.44 pts / −2.04 pts** |

   - **Worker-ratio discovery & ceiling sweep (`4,000 → 6,000` RPS):**

| Config (`api / workers / mocks`) | Target | Actual RPS | Dropped / Failed | k6 `avg / p95` | API `p95` avg | Delivery `p50 / p95` avg | In-Flight Max | Sink Pending (`ing / res` end) | Redis CPU (avg / max) | Host CPU (avg / max) | Artifact |
|---|---|---|---|---|---|---|---|---|---|---|---|
| `6 / 6 / 4` | 4,000 | 3,991.2/s | 0 / 0 | 16.8 / 82.6 ms | 29.4 ms | 2.83 / 10.25 ms | 24 | 500 / 500 | 35.3% / 48.1% | 68.1% / 91.0% | [run_20261204_160648.json](file:///home/nikhilyadav/projects/Webhook-Delivery-Platform/benchmarks/run_20261204_160648.json) |
| `5 / 5 / 4` | 4,500 | 4,281.4/s | 10,066 / 60 | 352.9 / 516.7 ms | 228.1 ms | 3.12 / 14.60 ms | 27 | 1,000 / 500 | 36.5% / 46.8% | 75.6% / 93.4% | [run_20261204_160807.json](file:///home/nikhilyadav/projects/Webhook-Delivery-Platform/benchmarks/run_20261204_160807.json) |
| `7 / 4 / 4` | 4,500 | **4,491.8/s** | **0 / 0** | **13.3 / 64.1 ms** | 33.3 ms | 2.89 / 11.05 ms | 45 | 1,000 / 500 | 35.8% / 47.2% | 68.8% / 92.2% | [run_20261204_161242.json](file:///home/nikhilyadav/projects/Webhook-Delivery-Platform/benchmarks/run_20261204_161242.json) |
| `8 / 4 / 4` | 5,000 | 4,981.1/s | 551 / 0 | 48.8 / 186.2 ms | 87.0 ms | 7.16 / 79.79 ms | 89 | 1,000 / 500 | 34.6% / 47.0% | 76.4% / 98.6% | [run_20261204_162437.json](file:///home/nikhilyadav/projects/Webhook-Delivery-Platform/benchmarks/run_20261204_162437.json) |
| `9 / 3 / 4` | 5,000 | 4,988.5/s | 219 / 0 | 22.0 / 98.5 ms | 39.0 ms | 7.14 / 58.79 ms | 822 | 1,500 / 1,000 | 32.8% / 41.6% | 72.5% / 94.5% | [run_20261204_162822.json](file:///home/nikhilyadav/projects/Webhook-Delivery-Platform/benchmarks/run_20261204_162822.json) |
| `10 / 2 / 2` | 5,000 | 4,988.6/s | 123 / 0 | **8.2 / 33.9 ms** | **14.3 ms** | 20.91 / 102.91 ms | 413 | 2,000 / 1,500 | 30.6% / 39.9% | **65.3% / 87.0%** | [run_20261204_163212.json](file:///home/nikhilyadav/projects/Webhook-Delivery-Platform/benchmarks/run_20261204_163212.json) |
| **`10 / 3 / 2`** | **5,500** | **5,488.2/s** | **101 / 0** | **35.2 / 143.2 ms** | **59.9 ms** | **36.58 / 159.96 ms** | **560** | **2,500 / 2,000** | **33.8% / 43.5%** | **74.5% / 98.4%** | [run_20261204_163509.json](file:///home/nikhilyadav/projects/Webhook-Delivery-Platform/benchmarks/run_20261204_163509.json) |
| `10 / 3 / 2` | 6,000 | 5,929.9/s | **2,754 / 0** | 118.0 / 290.9 ms | 173.1 ms | 138.59 / 413.53 ms | 1,295 | 3,000 / 2,500 | 38.3% / **55.65%** | 82.8% / **99.59%** | [run_20261204_163624.json](file:///home/nikhilyadav/projects/Webhook-Delivery-Platform/benchmarks/run_20261204_163624.json) |

---

## Whole-System Bottleneck Analysis & Why Go Next (S4)

### 1. Why `1:1` API-to-Delivery Workers Was Wrong (`~3 API : 1 Delivery` on Fast Destinations)
I initially assumed I needed equal API and delivery workers (`6+6`, `5+5`). The benchmarks proved that assumption wrong by **+37.5%** (`4,000 → 5,500` RPS on the same 16-core machine):
- **API workers (`uvicorn`) can't batch across client requests:** every `POST /events` runs Pydantic `EventCreate` validation, SHA-256 auth, `orjson` serialization, **1 unbatched Redis `EVALSHA`**, and 1 HTTP response (~550–600 RPS per API process when co-located).
- **Delivery workers (`aiohttp` + `results_batcher_loop`) batch both directions:** one worker reads up to `1,000` events in one `XREADGROUP`, multiplexes keep-alive HTTP requests asynchronously on `uvloop`, and flushes up to `500` results + ACKs in one `MULTI`/`EXEC`. Under fast `0 ms` mocks (`~3 ms` median delivery, Little's Law `4,500 × 0.0029s ≈ 13` in-flight), **each Python delivery worker handled ~1,800–2,500 RPS** (`3` workers sustained `5,582.5/s` at 5.5k target and burst-drained `6,652.6/s` at 6k target).
- **Important caveat:** That `10:3` ratio holds for fast destinations (`<50 ms`). With slower real-world endpoints (`200–500 ms`, e.g., `mock_destination.py`'s `dynamic_latency` with ~332 ms mean), Little's Law (`5,500 × 0.332 ≈ 1,826` in-flight) requires sizing delivery workers by socket/concurrency slots (`CONCURRENCY_POOL_SIZE = 1000`, `GLOBAL_ENDPOINT_CAP = 1000`).

### 2. Component-by-Component Bottleneck Ranking (Observed)
1. **#1 Bottleneck — API Ingestion CPU + Total Host Python CPU (`99.59%` at 6,000 RPS):**
   All 16 cores saturated running Python HTTP/JSON/Pydantic/RESP/Postgres work. Clean Python ceiling on this machine landed at **`5,500` RPS (`5,488.2` actual, `0.03%` drops, `0` errors)**, and **6,000 RPS** broke into the saturation knee (`2,754` drops, 3.3× latency jump, `1,295` max in-flight triggering `2,664` `webhook_retry` bouncer defers).
2. **#2 Bottleneck — Single-Process DB Sinks (`event_sink_worker` & `result_sink_worker`):**
   End-of-run `pending` climbed steadily with RPS: `500/500` (4k) → `1,000/500` (4.5k) → `2,000/1,500` (5k) → `2,500/2,000` (5.5k) → **`3,000/2,500` (6k)**. Because each sink runs as a single process (`batch=500`), Postgres persistence lags past ~4,000 RPS and holds back `retry_runner.py`'s `MINID` stream trimmer (`webhook_events` remained at `357,248` entries at 6k).
3. **#3 Bottleneck — Delivery Workers (`~2,000–2,500/s` per worker):**
   At `5,000` RPS with `workers=2`, `delivery_workers` pending spiked to `2,948` (`~2,500/s` each); `workers=3` handled `5,500` RPS cleanly and burst-drained `6,652.6/s` at `6,000` RPS.
4. **#4 (Not the Bottleneck Yet) — Redis Single Core (`55.65%` max at 6,000 RPS):**
   Even at `6,022` API RPS + `6,653` delivery RPS (`58,586` ops/s), Redis still had **~44% of its single core free**—meaning Python CPU prevents this architecture from ever reaching Redis's true single-core wall (`~12–13k` RPS extrapolated) on a single 8–16 core machine.

### 3. Why Moving Straight to Go (S4) Is the Exact Next Step
- **Why not keep tuning Python?** Round 1 cut Redis trips `14 → ~3`; Round 2 cut API CPU `1.27 → 0.43 ms` (`−66%`); Round 6 removed `asyncio.to_thread`, `local_metrics` Redis flushes, and `json.dumps` (`−18–24%` latency) and tuned process ratios (`10:3`). The remaining CPU is core Python framework/runtime overhead (Pydantic, FastAPI DI, `redis-py` RESP parsing, `aiohttp` framing).
- **On 8 dedicated Hetzner vCPUs** (`3,487` RPS at `95.98%` host CPU, Redis at `38.65%`) and **on 16 laptop threads** (`5,488` RPS clean / `5,930` saturated at `99.59%` host CPU, Redis at `55.65%`), **Python is the wall hiding Redis's ceiling**.
- **Go Migration Plan (keeping contracts identical for apples-to-apples comparison):**
  1. Port `delivery_worker` (`go-redis` + `net/http` + `crypto/hmac` + `prometheus/client_golang`) and `POST /events` ingestion in Go while preserving the **exact same Redis Streams/ZSET/Lua schema** (`webhook_events`, `webhook_retry`, `webhook_results`, `webhook_dlq`, `deferred`) and **exact same Prometheus metric names** (`http_requests_total`, `webhook_deliveries_total`, etc.).
  2. Scale DB sink workers (`2+` per group, or move sinks to Go + `pgx` `CopyFrom`/batching) so `ingestion_workers` doesn't pin the `MINID` trimmer.
  3. Re-run `run_bench.sh` against the same `Mission Control` dashboard on the same hardware to measure Python vs. Go directly and push Redis to 100% of its single core.

---

## Round 2 interview answers

**"Your handler takes ~1 ms but p50 is 100 ms. Where does it go?"** Queueing. In the closed test ~1,000 clients share 12 processes, so a request waits behind ~80 others; plus a 40 ms Nagle stall I later fixed. At a fixed 3,000/s, p50 was 1.6 ms.

**"Why 12 processes, not threads?"** The GIL: one thread per process runs Python at a time. Processes give parallel CPU; asyncio overlaps waiting inside each. Price: per-process caches and pools.

**"Why did your middleware cost 8 cores?"** The header was free; `BaseHTTPMiddleware` wasn't. It runs the app in a separate task with a response pipe and disconnect-watcher tasks. Rewritten as pure ASGI: −0.38 ms of 1.70, matching both the flame graph and a removal test.

**"p95 257 ms in one test and 4.9 ms in another. Which is true?"** Both. Closed measures the queue my own clients build at saturation; open at a fixed rate measures what users feel below capacity. I report latency as "p95 at X req/s".

**"Why not run at 100% CPU?"** Waiting grows ~ busy ÷ (1 − busy). I size at ~70% (÷ 0.7).

**"Why FastAPI + asyncio and not Go?"** Tuned Python costs ~0.43 ms/request on the API side; however, once full-pipeline delivery (`aiohttp` + signing + Postgres sinks) was added on 8 dedicated vCPUs, host Python CPU saturated at `~3,500` RPS while Redis still sat at `~39%` of one core. Go is the planned rewrite of the hot path (`delivery_worker` → `POST /events` ingest) on the same 8-vCPU hardware to unlock the Redis ceiling.

**"Why SHA-256 and not bcrypt for API keys?"** bcrypt protects low-entropy human passwords by making guesses slow. My keys are 256 random bits, so guessing is already impossible. SHA-256 costs ~1 µs vs ~100 ms (bcrypt at 20k/s would need 1,000+ cores and be a DoS vector), and it's deterministic, so the hash can be indexed and looked up; a salted hash can't. A server-side HMAC pepper is the step up if the DB leaking is a worry.

**"How does the API scale out?"** It's stateless: rate limits, idempotency, the queue and the shared cache live in Redis; per-process caches hold read-only or ≤ 30 s data. Round robin behind a load balancer (requests cost the same). Limits move to the shared pieces: single-core Redis and Postgres connection counts (PgBouncer).

**"Why a token bucket?"** Caps bursts at capacity instead of 2×, recovers gradually instead of a 59 s lockout, runs atomically in Lua on Redis's clock, and cost +0.5 µs per event.

---

## Known limits (written down on purpose)

| Limit | Worst case | Fix if needed |
|---|---|---|
| Order B duplicate gets a **new** `event_id` | rare duplicate the receiver can't match by ID | deterministic event IDs |
| Deliver-then-crash before recording | redelivery | receiver-side dedup (inherent) |
| Other processes' L1 after revoke | ≤ 30 s | pub/sub broadcast (TTL stays as backup) |
| Stale refill into L2 after `DEL` | ≤ 5 min, ~1 in 60,000 revocations | delayed double delete, shorter L2 TTL, leases |
| Endpoint cache (5 min) not cleared on endpoint update/delete | events go to an old URL or a deleted endpoint for ≤ 5 min | delete from cache on change + pub/sub, like the tenant cache |
| Negative cache (60 s) | an endpoint ID used *before* it was created stays 404 for ≤ 60 s | clear the missing-cache entry on create |
| Per-process caches and pools multiply | 12 processes × 7 connections = 84 Postgres connections per machine | PgBouncer (Round 5) |
| Local circuit breaker per worker (`local_circuit_breakers`) | each worker hits 1 failed request before opening its own 30s breaker | share breaker state in Redis only if endpoint count stays huge |
| Single `event_sink_worker` and `result_sink_worker` process | `ingestion_workers` / `results_ingestion_workers` fall behind (`3,000` / `2,500` pending at 6k RPS) and stall `MINID` trimming | run multiple sink consumers in each group + Postgres tuning (Round 5) |
| Redis is one core, and now the next shared wall once compute scales | Python saturates 16 threads at ~5.5k–6k RPS (Redis `55.65%`) and 8 vCPUs at ~3.5k RPS (Redis `39%`) | Go hot-path rewrite (S4) to push Redis to 100%; Redis Cluster if Redis maxes |
| No per-request access log | no log line per request | trace ID still stored in Postgres; sampled logging if needed |
| Admin routes unauthenticated (anyone can revoke any key) | security | auth on control plane (Round 7) |
| Redis snapshots during load (`used_cpu_*_children`) | extra CPU on another core | Round 5 |
| `0 ms` mock benchmarks don't stress high socket counts | `worker_in_flight_requests` stayed `≤1,295` at 6k; `dynamic_latency` (~332 ms mean) tests real concurrency | run separate `dynamic_latency=true` pass when benchmarking slow endpoints |

**Fixed since Round 2:** `/events` 404s not rate-limited · flat ~41 ms Nagle/delayed-ACK stall · canonical vs sent HMAC bytes mismatch (`OPT_SORT_KEYS` stored once at ingest) · Redis hot-path metric writes (`local_metrics` removed in favor of Prometheus pull scraping) · `approximate=True` stream trim leaving stale baseline messages.
**Parked ideas:** fat message as one JSON field (fewer Lua args, cheaper `XADD`) · pub/sub invalidation · HMAC pepper on API-key hashes · re-test Granian on a newer release · Go hot path (S4).

---

## Design decisions (short form)

| Decision | Why | Rejected | Revisit when |
|---|---|---|---|
| *(Round 1 & 6)* Prometheus pull `/metrics` + `metrics_collector` instead of Redis `local_metrics` | zero Redis hot-path writes for metrics; real p50/p95/p99 histograms + host sockets | 1s Redis `INCR` flush + `/metrics/summary` | — |
| Order B in the ingest script | loss is worse than duplication | key first (Order A) | never (at-least-once) |
| Rate limit counted before idempotency | protects Redis from retry storms (every request counts) | free retries | customers complain about retries |
| Lua for ingest, `MULTI`/`EXEC` for result + ACK | decision needed vs. always together | Lua everywhere (+23 µs) | — |
| Two-level tenant cache, 30 s L1 | bounded revocation, ~25% fewer trips | Redis only; memory only | instant revocation required |
| Not Redis Cluster | one key = one node; cheaper events first | sharding now | one Redis maxed after optimization |
| Not leases | ~100 refill queries per 5 min at peak; race rare and bounded | leases on every miss | hundreds of servers, or strict revocation |
| Trim with `MINID` at the slowest group, every 10 s | never deletes unread or un-ACKed events | `MAXLEN` (loses backlog); Redis 8.2 native options (I'm on Redis 7) | upgrade to Redis 8.2+ |
| **Round 2** | | | |
| Pure ASGI trace & Prometheus middlewares | `BaseHTTPMiddleware` cost ~0.38 ms/request (~8 cores at 20k) | keep it; drop tracing | middleware needs streaming/disconnect handling |
| No access log | 0.21 ms/request, mostly indirect | sampled logging now | debugging needs per-request lines |
| Explicit `--http httptools --loop uvloop` | C parser 26.7× cheaper; uvloop sets `TCP_NODELAY` (fixes 40 ms stall); `auto` hides what runs | rely on `auto` | — |
| Endpoint cache: single-flight + separate negative cache | no DB session per request; one query per stampede; bad IDs can't evict good ones | `asyncio.Lock` per key (dict grows forever); one shared cache | endpoints change often / need instant updates |
| Token bucket in shared Lua, Redis `TIME` | bursts ≤ capacity, gradual recovery, one clock, +0.5 µs | fixed window; sliding log (memory per request); sliding counter; GCRA (same result, harder to read) | need strict per-second smoothing |
| Stay on uvicorn | Granian +12–14% CPU and hung requests in my app | Granian | a release that fixes the hangs and measures cheaper |
| SHA-256 for API keys | keys are 256 random bits; deterministic = indexable; ~1 µs | bcrypt/argon2 (~100 ms, unindexable, DoS vector) | DB-leak threat → add HMAC pepper |
| **Round 3, 4 & 6** | | | |
| Just-in-time `free_slots` fetch + `inflight` set | prevents hoarding unread messages in RAM; crash-safe | static worker pool + big local queue | — |
| Cluster-aware `GLOBAL_ENDPOINT_CAP // active_workers` | isolates noisy neighbors and prevents downstream DDoS on scale-up | static per-worker cap; unthrottled bursts | per-endpoint dynamic rate config needed |
| Redis-native `deferred` ZSET + `LUA_MOVER_SCRIPT` | zero Postgres polling for retries; atomic promotion on Redis clock | Postgres `SELECT ... FOR UPDATE SKIP LOCKED` polling | multi-day scheduled retries beyond Redis RAM |
| Local circuit breaker + `4xx` fast-fail + `429 Retry-After` | stops wasting 2s–10s timeouts on dead/4xx endpoints; respects `429` windows | blind retries on 4xx/5xx | shared cross-worker breaker required |
| Canonical `orjson` once at ingest + inline `sign_payload` | removes `asyncio.to_thread` pool contention + 3× JSON conversions | `json.dumps` + `to_thread` on ~100 B payloads | very large (>1 MB) payloads |
| `node_exporter` with `network_mode: host` on `:9102` | exposes true VM sockets/FDs without colliding with `:9100`/`:9101` | bridge-networked `node_exporter` (hides host sockets) | — |

---

## The 7 rounds

| Round | Part | Status |
|---|---|---|
| **1** | Redis trips per event | **Done:** +74% throughput, −58% Redis CPU per event |
| **2** | API CPU per request | **Done:** −66% CPU per request (1.27 → 0.43 ms), 2.66× max throughput, 40 ms stall fixed, token bucket |
| **3** | Delivery speed: 6 in flight → thousands | **Done:** `aiohttp` (`CONCURRENCY_POOL_SIZE=1000`), just-in-time `free_slots`, ghost recovery, `results_batcher_loop`, cluster-aware `GLOBAL_ENDPOINT_CAP` |
| **4** | Delivery failures: retries, backoff, circuit breakers, DLQ | **Done:** Redis-native `deferred` ZSET + `LUA_MOVER_SCRIPT`, `30s` local circuit breakers, `4xx` fast-fail to `webhook_dlq`, `429 Retry-After` |
| 5 | Postgres: retention, partitioning, sink scaling (`2+` per group), PgBouncer | needed alongside Go above 4k–5k RPS |
| **6** | Proof: Prometheus/Grafana observability + automated benchmarks | **Done:** Prometheus, Grafana Mission Control, `node_exporter`, `redis_exporter`, `run_bench.sh` / `export_benchmark.py`, post-`64d9d48` Python ceiling documented (`~5,500` RPS clean / `6,000` wall on 16 threads) |
| 7 | Deploy + control-plane auth | planned |
| **S4** | **Go rewrite of hot path** (`delivery_worker` + `POST /events` ingest) keeping Redis/Prometheus contracts identical | **Next** |
