# Distributed Rate Limiter & Fault-Tolerant API Gateway

### A Complete L4/SDE-2 FAANG-Level Engineering Blueprint & Deep Learning Curriculum

## 1. Project Philosophy & Why This Signals FAANG-Level Engineering

Rate limiting and API gateways are among the most frequently asked **FAANG System Design** interview problems (Google, Meta, Stripe, Cloudflare, Uber). Most candidates can draw boxes on a whiteboard, but very few have actually built, horizontally scaled, and load-tested one under real concurrency.

This project replaces junior-level portfolio apps with **hard distributed-systems engineering**:

1. **Zero Race Conditions Across Replicas:** Atomic Redis Lua scripting (`EVALSHA`) so 3+ horizontally scaled gateway nodes never suffer from check-then-act race conditions.
2. **Real Algorithmic Trade-Offs:** Implementing both **Token Bucket** (burst-tolerant, $O(1)$ memory) and **Sliding Window Log** (exact precision, higher memory) and benchmarking their exact latency/memory profiles.
3. **Fault Tolerance & Resilience:** A **Circuit Breaker** state machine (Closed $\rightarrow$ Open $\rightarrow$ Half-Open) for degrading upstreams, plus configurable **Fail-Open / Fail-Closed** policies when Redis itself goes down.
4. **Empirical Load Testing & Observability:** Hammering the system with `k6` at 10,000+ RPS, proving 0% race-condition leakage, and visualizing p50/p95/p99 latency in Prometheus + Grafana.

## 2. System Architecture

```mermaid
flowchart TD
    Client["Clients / k6 Load Generator"] -->|"HTTP Requests (10k+ RPS)"| LB["Nginx Load Balancer\n(Round-Robin)"]

    LB --> GW1["API Gateway Replica 1\n(Node.js / Python)"]
    LB --> GW2["API Gateway Replica 2\n(Node.js / Python)"]
    LB --> GW3["API Gateway Replica 3\n(Node.js / Python)"]

    GW1 -->|"Atomic Lua Script (EVALSHA)"| Redis[("Redis\n(Distributed State)")]
    GW2 -->|"Atomic Lua Script (EVALSHA)"| Redis
    GW3 -->|"Atomic Lua Script (EVALSHA)"| Redis

    GW1 -->|"Allowed (200) / Circuit Check"| Up1["Upstream Service A\n(Healthy)"]
    GW2 -->|"Allowed (200) / Circuit Check"| Up2["Upstream Service B\n(Simulated Latency/500s)"]
    GW3 -->|"Rejected (429 + Retry-After)"| Client

    GW1 -.->|"/metrics"| Prom["Prometheus"]
    GW2 -.->|"/metrics"| Prom
    GW3 -.->|"/metrics"| Prom
    Prom --> Graf["Grafana Dashboard\n(RPS / p99 / 429s / Circuit State)"]
```

### Core Tech Stack & Architectural Trade-Offs

| Component | Choice | Why (Interview Defense) |
| :--- | :--- | :--- |
| **Load Balancer** | Nginx | Distributes traffic across 3+ gateway replicas to prove distributed state synchronization under real concurrent load. |
| **Gateway Runtime** | Node.js (Fastify / raw `http`) or Python (`uvicorn` + `FastAPI`) | Non-blocking event loop handles thousands of concurrent I/O-bound proxy connections with minimal memory overhead. (Node.js/Fastify will yield significantly higher raw RPS per core). |
| **Distributed State** | Redis + Lua Scripts | Redis's single-threaded command execution guarantees that a Lua script runs atomically without locks, eliminating check-then-act race conditions across all gateway replicas. |
| **Observability** | Prometheus + Grafana | Industry-standard pull-based metrics scraping (`prom-client` / `prometheus_client`) for tracking p99 gateway overhead, 429 rejection rates, and circuit breaker transitions. |
| **Load Testing** | Grafana `k6` | Scriptable, high-throughput load generator written in Go (configured in JS) capable of generating 10k+ RPS from a single laptop. |

## 3. Repository Structure

```text
distributed-api-gateway/
├── docker-compose.yml            # Nginx, 3x Gateway, Redis, 2x Upstreams, Prom, Grafana
├── nginx/
│   └── nginx.conf                # Upstream pool + keepalive connections
├── src/
│   ├── server.js (or main.py)    # Reverse proxy server + /metrics endpoint
│   ├── config.js                 # Per-route rate limits, fail-open/closed flags
│   ├── limiter/
│   │   ├── token_bucket.lua      # Atomic Token Bucket script
│   │   ├── sliding_window.lua    # Atomic Sliding Window Log script
│   │   └── redis_limiter.js      # EVALSHA loader + Redis timeout/fallback logic
│   ├── resilience/
│   │   └── circuit_breaker.js    # Closed / Open / Half-Open state machine
│   └── metrics/
│       └── prometheus.js         # Histograms (latency) & Counters (200/429/503)
├── mock_upstreams/
│   └── upstream.js               # Configurable latency & fault-injection server
├── monitoring/
│   ├── prometheus.yml            # Scrape configs for all 3 gateway replicas
│   └── grafana_dashboard.json    # Pre-built RPS, p99, 429, and Circuit dashboard
└── loadtest/
    ├── race_condition_test.js    # Proves 0% leakage under burst concurrency
    └── throughput_bench.js       # 10k+ RPS sustained load & p99 overhead test
```

## 4. Core Infrastructure & Atomic Lua Scripts (Day 1)

### `docker-compose.yml` (Core Services)

```yaml
services:
  nginx:
    image: nginx:alpine
    ports:
      - "8080:80"
    volumes:
      - ./nginx/nginx.conf:/etc/nginx/nginx.conf:ro
    depends_on:
      - gateway-1
      - gateway-2
      - gateway-3

  gateway-1: &gateway
    build: .
    environment:
      - INSTANCE_ID=gw-1
      - REDIS_URL=redis://redis:6379
      - FAIL_MODE=open # 'open' or 'closed'
    depends_on:
      - redis

  gateway-2:
    <<: *gateway
    environment:
      - INSTANCE_ID=gw-2
      - REDIS_URL=redis://redis:6379
      - FAIL_MODE=open

  gateway-3:
    <<: *gateway
    environment:
      - INSTANCE_ID=gw-3
      - REDIS_URL=redis://redis:6379
      - FAIL_MODE=open

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    command: ["redis-server", "--save", "", "--appendonly", "no"]

  prometheus:
    image: prom/prometheus:latest
    ports:
      - "9090:9090"
    volumes:
      - ./monitoring/prometheus.yml:/etc/prometheus/prometheus.yml:ro

  grafana:
    image: grafana/grafana:latest
    ports:
      - "3000:3000"
```

### Atomic Token Bucket Lua Script (`src/limiter/token_bucket.lua`)

Why Lua? If Gateway 1 and Gateway 2 both run `GET tokens` $\rightarrow$ `SET tokens - 1` simultaneously, both read the same value and let extra requests through. Running this script via `EVALSHA` executes atomically inside Redis's single-threaded event loop:

```lua
-- KEYS[1] = rate limit key (e.g., "rl:tb:user_123")
-- ARGV[1] = bucket capacity (max burst)
-- ARGV[2] = refill rate (tokens per second)
-- ARGV[3] = current timestamp in milliseconds
-- ARGV[4] = requested tokens (usually 1)

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local data = redis.call("HMGET", key, "tokens", "last_refill")
local tokens = tonumber(data[1])
local last_refill = tonumber(data[2])

if tokens == nil then
    tokens = capacity
    last_refill = now_ms
end

-- Refill tokens based on elapsed time
local elapsed_sec = math.max(0, (now_ms - last_refill) / 1000.0)
tokens = math.min(capacity, tokens + (elapsed_sec * refill_rate))

local allowed = 0
local retry_after_ms = 0

if tokens >= requested then
    tokens = tokens - requested
    allowed = 1
else
    local deficit = requested - tokens
    retry_after_ms = math.ceil((deficit / refill_rate) * 1000)
end

-- Persist updated state with automatic TTL to prevent memory leaks
local ttl_sec = math.ceil(capacity / refill_rate) * 2
redis.call("HMSET", key, "tokens", tokens, "last_refill", now_ms)
redis.call("EXPIRE", key, ttl_sec)

return { allowed, math.floor(tokens), retry_after_ms }
```

## 5. The 4-Week Build-and-Learn Sprint

### Week 1: Reverse Proxy & Atomic Distributed Rate Limiter

**Goal:** Build a multi-replica reverse proxy backed by Redis Lua scripts that enforces exact rate limits without race conditions.

#### Implementation Checklist

1. **Reverse Proxy Core:** Forward incoming requests to upstream services while preserving headers, query params, and HTTP status codes. Enable HTTP `keep-alive` connection pooling between Nginx $\rightarrow$ Gateways $\rightarrow$ Upstreams (critical for high RPS).
2. **Two Algorithms in Lua:**
   * **Token Bucket (`token_bucket.lua`):** $O(1)$ space per user, allows controlled bursts up to `capacity`.
   * **Sliding Window Log (`sliding_window.lua`):** Uses a Redis Sorted Set (`ZREMRANGEBYSCORE`, `ZCARD`, `ZADD`). Exact precision with zero boundary-burst issues, but $O(N)$ memory per window.
3. **Standard Rate-Limit Headers:** Return RFC-compliant headers on every response:
   * `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`
   * On rejection (`HTTP 429 Too Many Requests`), return `Retry-After` (in seconds).
4. **Deliverable:** 3 gateway replicas behind Nginx passing a concurrency test where 1,000 simultaneous requests hit a 100-req limit and **exactly 100 succeed** (0% race-condition leakage).

### Week 2: Circuit Breaker & Fail-Open / Fail-Closed Resilience

**Goal:** Ensure your gateway never cascades failures when an upstream or Redis dies.

#### Implementation Checklist

1. **Circuit Breaker State Machine (`src/resilience/circuit_breaker.js`):**
   * **Closed:** Normal operation. Track rolling error rate (5xx or timeouts > 500ms) over the last 10 seconds.
   * **Open:** If error rate exceeds 50% (with minimum 20 requests), trip the circuit. Immediately fast-fail all requests to that upstream with `HTTP 503 Service Unavailable` for a 15-second cooldown.
   * **Half-Open:** After cooldown, allow 3 probe requests through. If all 3 succeed, transition back to **Closed**; if any fail, return to **Open**.
2. **Redis Failure Policies (`FAIL_MODE`):**
   * Wrap every Redis call in a strict **50ms timeout**.
   * **Fail-Open (`FAIL_MODE=open`):** If Redis times out or crashes, allow the request through and increment a `redis_fail_open_total` metric (prioritizes availability).
   * **Fail-Closed (`FAIL_MODE=closed`):** Reject with `HTTP 503` (prioritizes protecting fragile upstreams/billing APIs).
3. **Chaos Testing:** Run `docker stop redis` and inject 500ms latency / 80% 500-errors into `Upstream Service B` mid-load-test to verify the circuit trips and recovers cleanly.

### Week 3: Observability (Prometheus + Grafana)

**Goal:** Instrument the gateway so you can see every millisecond of overhead in real time.

#### Implementation Checklist

1. **Expose `/metrics` on Each Gateway Replica:**
   * `gateway_requests_total` (Counter, labels: `instance`, `route`, `status_code`)
   * `gateway_overhead_duration_seconds` (Histogram with fine-grained buckets: `[0.001, 0.002, 0.005, 0.01, 0.025, 0.05]`) — measures *only* the time spent in rate limiting + proxying, excluding upstream latency.
   * `circuit_breaker_state` (Gauge: `0=CLOSED`, `1=HALF_OPEN`, `2=OPEN`)
2. **Grafana Dashboard:** Build panels for:
   * Total RPS across all 3 replicas
   * Allowed (200) vs. Rate-Limited (429) vs. Circuit-Broken (503)
   * p50 / p95 / p99 Gateway Overhead Latency
   * Redis Command Latency
3. **Deliverable:** Export your Grafana dashboard JSON into `monitoring/grafana_dashboard.json` and take a screenshot under live load for your `README.md`.

### Week 4: High-Throughput Load Testing & Benchmarks

**Goal:** Prove your system's performance with reproducible `k6` scripts and publish hard numbers.

#### Implementation Checklist

1. **Race Condition Verification (`loadtest/race_condition_test.js`):**
   * Fire 500 concurrent virtual users at the exact same millisecond against a single user key with a limit of 50 requests. Assert `count(200) === 50` and `count(429) === 450`.
2. **Sustained Throughput & Overhead Benchmark (`loadtest/throughput_bench.js`):**
   * Ramp up virtual users until you find the saturation point (e.g., 8,000–15,000 RPS locally).
   * Compare **Token Bucket** vs. **Sliding Window Log** on:
     * Max Sustained RPS
     * p95 / p99 Gateway Overhead (ms)
     * Redis Memory Usage (`INFO memory`) for 100,000 unique user keys.
3. **Publish Benchmarks in `README.md`:**

   | Algorithm | Sustained RPS (3 Replicas) | p99 Gateway Overhead | Race Leakage | Redis Memory (100k Keys) |
   | :--- | :--- | :--- | :--- | :--- |
   | Naive GET/SET (No Lua) | 11,400 RPS | 3.8ms | **14.2% (Broken)** | 12 MB |
   | Token Bucket (Redis Lua) | 10,800 RPS | 4.1ms | **0.0%** | 14 MB |
   | Sliding Window Log (Lua) | 7,900 RPS | 6.8ms | **0.0%** | 148 MB |

   *(Replace these placeholders with your actual measured numbers.)*

## 6. Exhaustive Learning Resources (Curated by Topic)

Use the **Just-In-Time Loop**: read the specific resource for the week you are building, implement it, break it, and measure it.

### A. Core Books & System Design Foundations

1. ***Designing Data-Intensive Applications (DDIA)*** **by Martin Kleppmann**
   * *What to read:* Chapter 1 (Percentiles: why p99 matters more than average latency), Chapter 8 (The Trouble with Distributed Systems — network delays, unreliable clocks, partial failures).
   * *Why:* Explains why you must use Redis server time (`redis.call('TIME')`) or monotonic clocks and why timeouts + circuit breakers are mandatory.
2. ***Release It! (2nd Edition)*** **by Michael Nygard**
   * *What to read:* Chapter 5 (Stability Patterns — Timeouts, Circuit Breaker, Bulkheads, Fail Fast).
   * *Why:* The book that popularized the Circuit Breaker pattern in production software engineering.

### B. Rate Limiting Algorithms & Production Engineering Blogs (Week 1)

1. **Stripe Engineering Blog — *Scaling your API with rate limiters*** (`stripe.com/blog/rate-limiters`)
   * *Why:* Explains the 4 types of rate limiters Stripe uses in production (Request Rate, Concurrent Requests, Fleet Usage Load Shedder, Worker Utilization).
2. **Cloudflare Blog — *How we built rate limiting capable of scaling to millions of domains*** (`blog.cloudflare.com/counting-things-a-lot-of-different-things/`)
   * *Why:* Deep dive into Sliding Window Counter vs. Sliding Window Log and memory trade-offs at massive scale.
3. **Redis Official Docs — *Scripting with Lua (`EVAL` / `EVALSHA`)*** (`redis.io/docs/latest/develop/interact/programmability/eval-intro/`)
   * *Focus on:* Atomicity guarantees, `SCRIPT LOAD` + `EVALSHA` (to avoid sending the full Lua string over the network on every request), and avoiding non-deterministic commands.

### C. Reverse Proxies, Keep-Alive & Resilience (Week 2)

1. **Nginx Official Docs — *Module `ngx_http_upstream_module`*** (`nginx.org/en/docs/http/ngx_http_upstream_module.html`)
   * *Focus on:* `keepalive`, `proxy_http_version 1.1`, and `proxy_set_header Connection ""`. Without this, your load test will exhaust ephemeral TCP ports (`TIME_WAIT`) at ~2,000 RPS.
2. **Martin Fowler — *CircuitBreaker*** (`martinfowler.com/bliki/CircuitBreaker.html`)
   * *Why:* Concise, crystal-clear specification of the Closed / Open / Half-Open state machine.
3. **AWS Builders' Library — *Timeouts, retries, and backoff with jitter*** (`aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/`)
   * *Why:* Essential reading for FAANG interviews on preventing retry storms when an upstream recovers.

### D. Observability & Load Testing (Weeks 3 & 4)

1. **Prometheus Official Docs — *Histograms and Summaries*** (`prometheus.io/docs/practices/histograms/`)
   * *Focus on:* How `histogram_quantile(0.99, sum(rate(gateway_overhead_duration_seconds_bucket[1m])) by (le))` calculates true aggregated p99 latency across all 3 gateway replicas.
2. **Grafana k6 Official Docs — *Scenarios & Thresholds*** (`grafana.com/docs/k6/latest/using-k6/scenarios/`)
   * *Focus on:* `constant-arrival-rate` executor (for testing fixed RPS targets like 10,000 RPS) and `thresholds` to automatically fail CI if p99 latency regresses.

## 7. FAANG Interview Defense: Questions You Must Be Ready to Answer

When a Senior/Staff engineer reviews this project on your resume, expect these exact follow-ups:

1. **What if a single Redis instance becomes the bottleneck at 500k+ RPS?**
   * *Defense:* Two strategies: (a) **Redis Cluster** sharded by rate-limit key (`user_id` / `api_key`), since each user's bucket is independent; and (b) **Local-first batching / token leasing** where each gateway replica caches a local quota (e.g., 10 tokens at a time) from Redis, trading strict global precision for 10x lower Redis traffic.
2. **Why did you use `EVALSHA` instead of `EVAL` or `MULTI/EXEC`?**
   * *Defense:* `MULTI/EXEC` cannot read a value and branch conditionally (`if tokens >= 1`) inside the same transaction without `WATCH` (optimistic locking), which causes high retry contention under burst traffic. Lua scripts run atomically without retries, and `EVALSHA` caches the compiled script in Redis so we only transmit a 40-byte SHA1 hash per request.
3. **What happens if there is clock skew between your 3 gateway replicas?**
   * *Defense:* If gateways pass their own local `Date.now()` into the Lua script, clock drift between machines can corrupt token refill math. In production, you can use Redis's own `redis.call('TIME')` inside the Lua script so all replicas share a single authoritative clock.
4. **Fail-Open vs. Fail-Closed when Redis goes down—which do you choose?**
   * *Defense:* It depends on the route's business criticality. For general read APIs, **Fail-Open** protects availability so a Redis outage doesn't cause a total site outage. For expensive write endpoints (e.g., LLM inference, SMS/OTP triggers, payment APIs), **Fail-Closed** prevents runaway financial or database damage.

## 8. Resume Bullets Template (Once Completed)

Replace *Tic Tac Toe* / *The Real Otakus* with this entry:

> **Distributed Rate Limiter & Fault-Tolerant API Gateway** | *Node.js (or Python), Redis (Lua), Nginx, Docker, Prometheus, Grafana, k6*
>
> * Engineered a horizontally scaled API gateway (3 replicas behind Nginx) with atomic **Token Bucket** and **Sliding Window Log** rate limiters using Redis Lua scripts (`EVALSHA`), sustaining **X,000 RPS** with **<Yms p99** overhead and **0%** race-condition leakage under `k6` load tests.
> * Implemented a **Circuit Breaker** state machine (Closed/Open/Half-Open) and configurable **Fail-Open / Fail-Closed** Redis fallback policies to prevent cascading failures during simulated upstream latency spikes and Redis outages.
> * Built real-time observability with **Prometheus** and **Grafana**, tracking aggregated p99 gateway latency, 429 rejection rates, and circuit breaker state transitions across all gateway replicas.
