# Distributed Rate Limiter & API Gateway

[![CI Build & Test](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=github-actions&logoColor=white)](.github/workflows/ci.yml)
[![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk&logoColor=white)](https://openjdk.org/projects/jdk/21/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.4-6DB33F?logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Redis](https://img.shields.io/badge/Redis-7.4%20Lua%20Cluster-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.8%20KRaft-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](docker-compose.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A high-throughput, reactive **Distributed API Gateway & Rate Limiter** engineered with **Java 21**, **Spring Cloud Gateway (WebFlux/Netty)**, **atomic Redis Lua scripts** (compatible with **Redis Cluster**), **Apache Kafka** asynchronous violation streaming, and **Prometheus/Grafana** observability.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["Client Traffic<br/>(IP / API Key / User ID)"] -->|"HTTP Request"| GW["API Gateway Service<br/>(Spring Cloud Gateway / Netty)"]

    subgraph CriticalPath["Critical Request Path (Non-Blocking Reactive)"]
        GW -->|"1. Local Cache Lookup<br/>(PolicyRegistryService)"| Policy["Route Policy<br/>(Token Bucket / Sliding Window)"]
        Policy -->|"2. Single EVALSHA<br/>(< 50ms timeout)"| Redis[("Redis 7.4 / 6-Node Cluster<br/>Atomic Lua Scripts")]
        Redis -->|"Allowed / Remaining / Reset"| GW
    end

    GW -->|"200 OK + X-RateLimit-* Headers"| Downstream["Downstream Microservices<br/>(/api/orders, /api/payments, /api/search)"]

    subgraph AsyncAudit["Decoupled Security Audit Pipeline (Zero Critical-Path Blocking)"]
        GW -.->|"429 Violation<br/>O(1) Bounded Queue"| Queue["ArrayBlockingQueue<br/>+ Background Dispatcher"]
        Queue -->|"Async Batched Produce"| Kafka[("Apache Kafka (KRaft)<br/>rate-limit.violations")]
        Kafka --> Audit["Audit Service<br/>(Dedup + Burst Abuse Detector)"]
        Kafka -.->|"Poison / Exhausted Retries"| DLQ[("rate-limit.violations.dlq")]
        Audit --> DB[("Audit Store & REST API<br/>/api/v1/audit/*")]
    end

    GW -->|"/actuator/prometheus"| Prom["Prometheus"]
    Audit -->|"/actuator/prometheus"| Prom
    Prom --> Grafana["Grafana Dashboard"]
```

---

## Key Engineering Highlights

### 1. Atomic Redis Lua Algorithms (`O(1)` Time & Space)
Both rate-limiting algorithms execute atomically inside Redis via `EVALSHA` (cached SHA1 script execution), eliminating check-then-set race conditions across concurrent gateway replicas:

- **Token Bucket ([`token_bucket.lua`](gateway-service/src/main/resources/scripts/token_bucket.lua))**
  - Maintains fractional token replenishment at millisecond precision inside a single Redis Hash (`tokens`, `last_refill_ms`).
  - Supports controlled traffic bursts up to `burstCapacity` while enforcing sustained `refillRatePerSecond` (ideal for payment or write endpoints like `/api/payments/**`).
  - Automatically expires idle buckets via `EXPIRE` and clamps `elapsed_ms >= 0` to tolerate minor NTP clock drift across gateway nodes.

- **Sliding Window Counter ([`sliding_window_counter.lua`](gateway-service/src/main/resources/scripts/sliding_window_counter.lua))**
  - Computes a weighted count across the previous and current time windows:
    $$\text{estimated\_count} = \left(\text{prev\_count} \times \frac{\text{window\_ms} - \text{elapsed\_ms}}{\text{window\_ms}}\right) + \text{curr\_count}$$
  - Eliminates fixed-window boundary burst spikes (2x limit leakage at window edges) while keeping memory strictly **$O(1)$ per client key**—unlike Sorted Set (`ZSET`) sliding-window logs that grow $O(N)$ with request volume.

### 2. Redis Cluster Hash-Tag Compatibility
Multi-key Lua scripts in Redis Cluster fail with `CROSSSLOT` errors unless all keys hash to the same shard slot. [`RedisClusterKeyBuilder`](rate-limiter-core/src/main/java/com/kartikey/ratelimiter/core/util/RedisClusterKeyBuilder.java) embeds a sanitized hash tag `{routeId:clientKey}` in every key:
- Token Bucket: `rl:tb:{payments-service:merchant-42}`
- Sliding Window Counter: `rl:swc:{orders-service:203.0.113.10}:<prevWindow>` and `rl:swc:{orders-service:203.0.113.10}:<currWindow>`

Both keys share `{orders-service:203.0.113.10}`, guaranteeing single-slot Lua execution across clustered Redis masters. User-supplied braces/whitespace are stripped to prevent hash-tag injection.

### 3. Decoupled Asynchronous Kafka Audit Pipeline
Security observability is completely decoupled from the HTTP request path via [`AsyncViolationAuditPublisher`](gateway-service/src/main/java/com/kartikey/ratelimiter/gateway/audit/AsyncViolationAuditPublisher.java):
- On a `429 Too Many Requests` breach, the reactive Netty thread performs an $O(1)$ non-blocking `offer()` into a bounded `ArrayBlockingQueue` (`queueCapacity: 20000`).
- A dedicated background dispatcher thread drains the queue and ships `RateLimitViolationEvent` payloads to Kafka (`rate-limit.violations`) using batched compression (`linger.ms=10`, `acks=1`, `max.block.ms=250`).
- If Kafka experiences latency or downtime, the gateway response path remains unaffected; if the bounded queue saturates, overflow events are dropped and tracked via `ratelimit_audit_events_dropped_total` rather than exhausting JVM heap.
- [`audit-service`](audit-service) consumes violations with `ErrorHandlingDeserializer`, retries transient errors, routes poison-pill records to `rate-limit.violations.dlq`, deduplicates redeliveries by `eventId`, and runs a sliding-window [`BurstAbuseDetector`](audit-service/src/main/java/com/kartikey/ratelimiter/audit/service/BurstAbuseDetector.java) to flag repeat offenders.

### 4. Fault Tolerance & Dynamic Runtime Policy Control
- **Fail-Open vs. Fail-Closed**: Each route defines a `FailurePolicy` (`FAIL_OPEN` for read/search endpoints, `FAIL_CLOSED` for payment/sensitive endpoints) enforced against a strict `50ms` Redis timeout budget.
- **Hot Policy Updates**: Operators can switch algorithms (`TOKEN_BUCKET` $\leftrightarrow$ `SLIDING_WINDOW_COUNTER`), adjust thresholds, or disable throttling at runtime via `/admin/rate-limits/{routeId}` without restarting gateway nodes.

---

## Project Structure

```text
distributed-rate-limiter-gateway/
├── rate-limiter-core/           # Shared domain records, policies, Kafka event schemas, Cluster key builder
├── gateway-service/             # Reactive Spring Cloud Gateway, Redis Lua engine, async Kafka producer, Admin API
├── audit-service/               # Kafka violation consumer, DLT error handling, burst abuse detector, query API
├── downstream-mock-service/     # Lightweight reactive downstream service for routing & load benchmarks
├── observability/
│   ├── prometheus/              # Prometheus scrape configuration
│   └── grafana/                 # Provisioned datasource & pre-built Rate Limiter Grafana dashboard
├── benchmarks/                  # k6 load-testing suite targeting 15,000+ RPS & Prometheus latency check
├── docker-compose.yml           # Full local stack (Redis, Kafka KRaft, Gateway, Audit, Downstream, Prometheus, Grafana)
├── docker-compose.cluster.yml   # 6-node Redis Cluster (3 masters + 3 replicas) + 2 gateway nodes
└── .github/workflows/ci.yml     # Maven build, unit + Testcontainers verification, Docker image build
```

---

## Quick Start

### Prerequisites
- **Docker & Docker Compose** (no local Java or Maven installation required to run the containerized stack)
- *(Optional for local dev/testing)* **Java 21** & **Maven 3.9+**

### Option A: Run Full Stack (Standalone Redis + Kafka KRaft + Observability)
```bash
docker compose up --build
```

Exposed endpoints once healthy:
| Service | URL | Purpose |
| :--- | :--- | :--- |
| **API Gateway** | `http://localhost:8080` | Rate-limited proxy routes + `/admin/rate-limits` |
| **Audit Service** | `http://localhost:8081` | Violation query API (`/api/v1/audit/*`) |
| **Downstream Mock** | `http://localhost:8082` | Direct downstream service |
| **Prometheus** | `http://localhost:9090` | Metrics scraping & PromQL |
| **Grafana** | `http://localhost:3000` | Pre-provisioned dashboard (`admin` / `admin`) |

### Option B: Run Clustered Topology (6-Node Redis Cluster + 2 Gateway Replicas)
Demonstrates cross-node rate limiting with two stateless gateway instances (`:8080` and `:8083`) sharing a 6-node sharded Redis Cluster (3 masters + 3 replicas):
```bash
docker compose -f docker-compose.cluster.yml up --build
```

---

## API Walkthrough

### 1. Send Protected Requests & Inspect Rate-Limit Headers
```bash
# Sliding Window Counter route (default: 100 req / 60s per IP)
curl -i http://localhost:8080/api/orders/101

# Token Bucket route (default: burst 20, refill 10/sec per X-API-Key)
curl -i -X POST http://localhost:8080/api/payments/authorize \
  -H "X-API-Key: merchant-alpha"
```

Every response includes standard headers:
```http
X-RateLimit-Limit: 20
X-RateLimit-Remaining: 19
X-RateLimit-Reset: 1
X-RateLimit-Algorithm: TOKEN_BUCKET
```

When the quota is exhausted, the gateway returns `429 Too Many Requests`:
```json
{
  "status": 429,
  "error": "Too Many Requests",
  "message": "Rate limit exceeded for route 'payments-service'. Retry after 1s.",
  "routeId": "payments-service",
  "algorithm": "TOKEN_BUCKET",
  "limit": 20,
  "remaining": 0,
  "retryAfterSeconds": 1,
  "path": "/api/payments/authorize",
  "timestamp": "2026-12-12T00:00:00Z"
}
```

### 2. Update Route Policies Dynamically at Runtime
Switch `orders-service` from Sliding Window Counter to Token Bucket without restarting the gateway:
```bash
curl -X PUT http://localhost:8080/admin/rate-limits/orders-service \
  -H "Content-Type: application/json" \
  -d '{
    "algorithm": "TOKEN_BUCKET",
    "keyResolverType": "API_KEY",
    "failurePolicy": "FAIL_OPEN",
    "limit": 50,
    "windowSeconds": 60,
    "refillRatePerSecond": 25.0,
    "burstCapacity": 50,
    "requestedTokens": 1,
    "enabled": true
  }'
```
Reset a route back to YAML defaults:
```bash
curl -X DELETE http://localhost:8080/admin/rate-limits/orders-service
```

### 3. Query Asynchronous Kafka Audit Logs & Top Offenders
```bash
# Recent rate-limit violations
curl http://localhost:8081/api/v1/audit/violations?routeId=payments-service

# Top offending clients in the last 60 minutes
curl http://localhost:8081/api/v1/audit/top-offenders?windowMinutes=60&limit=10

# Aggregated violation statistics & abuse alerts
curl http://localhost:8081/api/v1/audit/stats?windowMinutes=60
```

---

## Benchmarking & Sub-3ms Latency Verification

A reproducible **k6** load-testing suite is provided in [`benchmarks/k6-rate-limit-benchmark.js`](benchmarks/k6-rate-limit-benchmark.js) targeting `/api/benchmark/ping` across distributed client buckets (`X-API-Key`).

Run a 15,000 RPS benchmark (requires `k6` or `docker`):
```bash
chmod +x benchmarks/run-benchmark.sh
TARGET_RPS=15000 DURATION=30s ./benchmarks/run-benchmark.sh
```

The gateway records nanosecond-precision Redis Lua evaluation latency in Micrometer histogram `ratelimit_redis_eval_duration_seconds` (with `1ms`, `2ms`, `3ms`, `5ms`, `10ms` SLO buckets). Check live p50 / p95 / p99 Lua evaluation latency in Prometheus (`http://localhost:9090`) or Grafana (`http://localhost:3000`):
```promql
histogram_quantile(0.99, sum by (le) (rate(ratelimit_redis_eval_duration_seconds_bucket[1m]))) * 1000
```

---

## Testing

The test suite combines fast Mockito/Reactor unit tests with **Testcontainers** (`redis:7.4-alpine` and `apache/kafka-native:3.8.0`) integration tests covering Lua atomicity under concurrency, sliding-window decay math, dynamic policy updates, `429` header enforcement, and end-to-end Kafka audit delivery:

```bash
# Run all unit and integration tests (Docker required for Testcontainers suites)
mvn clean verify
```

> Note: Testcontainers integration suites use `@Testcontainers(disabledWithoutDocker = true)` so unit tests still execute cleanly in environments without a Docker daemon.

---

## License

Licensed under the [MIT License](LICENSE) — Kartikey Tripathi.
