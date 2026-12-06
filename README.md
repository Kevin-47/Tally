<!-- Author: kevingeorge -->
<div align="center">

# `Tally - payments-platform-core`

**Distributed Double-Entry Ledger · Real-Time Fraud Engine · Inventory TTL Reservations · Orchestrated Checkout Saga**

[![CI](https://github.com/Kevin-47/payments-platform-core/actions/workflows/ci.yml/badge.svg)](https://github.com/Kevin-47/payments-platform-core/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.26-00ADD8?style=flat-square&logo=go&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-Redpanda-E5484D?style=flat-square&logo=apachekafka&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?style=flat-square&logo=redis&logoColor=white)
![Prometheus](https://img.shields.io/badge/Prometheus-Metrics-E6522C?style=flat-square&logo=prometheus&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-Dashboards-F46800?style=flat-square&logo=grafana&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-007EC6?style=flat-square)

**Made by:** `kevingeorge`

</div>

---

**`Tally - payments-platform-core`** is a production-grade payments and checkout core written in Go. It solves the hardest distributed systems problems in moving money — **double-entry correctness**, **idempotent retries**, **two-phase authorization holds**, **pre-execution fraud scoring**, **oversell-proof inventory reservations with TTL**, **Redis-locked orchestrated sagas with crash recovery**, and **transactional outbox + DLQ event pipelines**.

```bash
make race     # go test -race ./...   concurrency, idempotency, fraud, inventory & saga proofs
make run      # go run ./cmd/ledger   in-memory ledger & hold lifecycle demo
docker compose up -d --build          # full stack: Postgres, Redpanda, Redis, Prometheus, Grafana
```

![loadtest against the compose stack: thousands of concurrent transfers, ending in INVARIANT OK — money conserved](docs/loadtest.gif)

---

## Live Verification & Screenshots

### 1. Concurrent Load Test (`INVARIANT OK — 718 req/s`)
32 concurrent workers executing 7,185 transfers against PostgreSQL (`p50: 39.4ms`, `p99: 222.4ms`) with zero lost updates and exact money conservation (`sum=50000000`):

![Concurrent Load Test Result](docs/loadtest-result.png)

### 2. Ops Web Console (`GET /console`)
Live operational dashboard showing **Ledger Reconciliation** (`clean`, `7,188` transfers & `55` accounts checked, `0` mismatches), **Fraud Pre-Check** (`score: 90`, `block`), **Order Saga Checkout** (`CONFIRMED`), **Notifications**, and **Event Schema Registry (`v1`)**:

![Ops Web Console](docs/ops-console.jpg)

### 3. Grafana Observability Dashboard (`:3000`)
Real-time throughput, p99 request latency, transactional outbox backlog draining to `0`, and outbox lag:

![Grafana Ledger Dashboard](docs/grafana-ledger.png)

---

## Tech Stack

| Layer | Technology | Role in `payments-platform-core` | Status |
| :--- | :--- | :--- | :--- |
| **Core & Services** | Go `1.26` (`net/http`, `gRPC`) | Double-entry ledger, fraud engine, inventory, order saga orchestrator | Implemented |
| **System of Record** | PostgreSQL `16` (`pgx/v5`) | ACID transactions, `FOR UPDATE` row locks, DB zero-sum balance trigger, outbox & saga state | Implemented |
| **Distributed Locks** | Redis `7` (`go-redis/v9`) | Atomic `SET NX PX` + Lua compare-and-delete saga locks (with `MemLocker` fallback) | Implemented |
| **Event Backbone** | Kafka / Redpanda (`kafka-go`) | At-least-once outbox relay (`FOR UPDATE SKIP LOCKED`), idempotent consumer & `.dlq` topic | Implemented |
| **Observability** | Prometheus + Grafana | HTTP/gRPC latency, outbox lag, fraud scores, inventory expirations, order saga outcomes | Implemented |
| **Testing** | `testing`, `FuzzTransfers`, Testcontainers | Conformance suite (`ledgertest`), race proofs, real Postgres integration tests | Implemented |
| **Gateway & Rate Limit** | API Gateway + SteadyFlow (Phase 5) | Edge auth, Redis+Lua rate limiting, correlation IDs, notifications | Implemented |
| **Tracing & Analytics** | OpenTelemetry + ClickHouse + Reconcile (Phase 6) | W3C `trace_id` propagation, ClickHouse sink, circuit breakers, scheduled reconciliation, schema registry | Implemented |

---

## System Architecture & Flow

### End-to-End Platform Architecture

```mermaid
flowchart TB
    client([Client / API Gateway]) -->|HTTP :8080| rest["REST API"]
    client -->|gRPC :9090| grpc["gRPC API"]

    subgraph core["payments-platform-core (cmd/server)"]
        rest --> saga["Order Saga Orchestrator<br/>(order/)"]
        rest --> inv["Inventory Service<br/>(inventory/ · TTL Sweeper)"]
        rest --> led["Ledger Service<br/>(ledger · Holds · Multi-Leg)"]
        grpc --> led

        led -->|"Pre-execution check"| fraud["Fraud Detection Engine<br/>(fraud/ · 12 Rules)"]
        saga -->|"1. Reserve TTL"| inv
        saga -->|"2. Authorize + Fraud"| led
        saga -->|"3. Capture & Commit"| led
    end

    saga <-->|"SET NX PX + Lua"| redis[("Redis 7<br/>Distributed Saga Locks")]
    core -->|"ACID TX + Outbox"| pg[("PostgreSQL 16<br/>accounts · entries · holds<br/>inventory · orders · saga_steps<br/>outbox · processed_events · dlq")]

    relay["Outbox Relay<br/>(FOR UPDATE SKIP LOCKED)"] -->|"Poll & Stamp"| pg
    relay -->|"At-least-once"| kafka[["Kafka / Redpanda<br/>ledger.transfers · *.dlq"]]
    kafka --> consumer["Idempotent Consumer<br/>(internal/consumer · Exponential Backoff)"]
    consumer -->|"Dedupe / Poison"| pg

    core -.->|"/metrics"| prom["Prometheus :9091"] --> graf["Grafana :3000"]
```

### Orchestrated Checkout Saga & Compensations

An orchestrator in [`order/`](order/) drives each checkout through a persisted PostgreSQL state machine so in-flight sagas survive crashes and resume automatically on startup (`ResumeInFlight`):

```mermaid
stateDiagram-v2
    [*] --> PENDING: CreateOrder (idempotent)
    PENDING --> RESERVED: StockReserved (TTL)
    PENDING --> CANCELLED: Stock unavailable

    RESERVED --> AUTHORIZED: PaymentAuthorized (fraud pass)
    RESERVED --> COMPENSATING: Fraud reject / Auth fail
    COMPENSATING --> REJECTED: StockReleased (fraud)
    COMPENSATING --> PAYMENT_FAILED: StockReleased (auth)

    AUTHORIZED --> CONFIRMED: PaymentCaptured + StockCommitted
    AUTHORIZED --> COMPENSATING: Capture failed
    COMPENSATING --> CANCELLED: HoldVoided + StockReleased

    CONFIRMED --> [*]
    REJECTED --> [*]
    PAYMENT_FAILED --> [*]
    CANCELLED --> [*]
```

---

## Core Modules

### 1. Double-Entry Ledger & Authorization Holds (`ledger`, `postgres/`)
- **Zero-sum invariant**: Every transfer posts balanced `entries` summing to zero (`AssertBalanced` in Go + deferred constraint trigger in PostgreSQL [`migrations/0003_entries_must_balance.sql`](migrations/0003_entries_must_balance.sql)).
- **Integer minor units**: `Money` is `int64` (e.g. cents) — never floating point.
- **Two-phase holds**: `Authorize` fences off funds (`Available = Balance - Held`), `Capture` settles full or partial amounts and releases the remainder, `Void` releases cleanly, and `ExpireHolds` sweeps expired holds.
- **Idempotency**: Every write requires an `IdempotencyKey` (`UNIQUE` in Postgres); retries return the original result, while parameter mismatches fail with `409 idempotency_conflict`.

![the demo: idempotent replay applies once; a 200 hold captures 120 and releases 80](docs/demo.gif)

### 2. Real-Time Fraud Detection Engine (`fraud/`)
Before any `Transfer`, `Post`, or `Authorize` moves money or reserves funds, `ledger.Service` enriches the request with live account balances, destination balance, and entry history, then scores it (`0–100` → `allow` / `review` / `block`):
- **Watchlists**: `blocklist_source`, `blocklist_destination` (immediate `100` block), and `allowlist` bypass.
- **Account Drain & Mule Heuristics**: `account_drain` detects draining ≥ 90% of available funds, with extra weight for `0`-balance destination accounts.
- **Sliding-Window Velocity & Fan-Out**: `velocity_count`, `velocity_volume`, and `fan_out` — **deduplicated on `IdempotencyKey`** so safe retries never inflate velocity.
- **Structuring & Anomaly Detection**: `structuring` (repeated near-threshold txns), `amount_anomaly` (spike vs. account average), and `new_account_high_value`.
- **Contextual Signals**: `high_risk_method`, `high_risk_category`, `geo_mismatch`, and `weekend_high_value`.
- **Dry-Run & Pre-Check**: `FRAUD_DRY_RUN=true` for shadow mode; `POST /v1/fraud/evaluate` for pre-checks without moving money.

### 3. Inventory Service with TTL Reservations (`inventory/`)
- **Oversell prevention**: `SELECT ... FOR UPDATE` row locks + `CHECK (reserved >= 0 AND reserved <= total)` in PostgreSQL.
- **TTL lifecycle**: `Reserve` (with `ttl_seconds`) → `Commit` (decrements `total` and `reserved`) or `Release` (restores `available`).
- **Automatic background sweeper**: `cmd/server` sweeps expired reservations every `INVENTORY_EXPIRE_INTERVAL` (default `5s`) using `FOR UPDATE SKIP LOCKED`, emitting `stock.expired` outbox events.

### 4. Transactional Outbox, Idempotent Consumers & DLQ (`internal/outbox/`, `internal/consumer/`)
- **No dual-write bugs**: Domain state changes and `outbox` rows commit in the same PostgreSQL transaction.
- **Idempotent consumption**: `processed_events` table keyed on `(consumer_group, event_id)` deduplicates at-least-once Kafka deliveries.
- **Exponential backoff & DLQ**: Failed messages retry with exponential backoff, then route to `dlq_events` + `<topic>.dlq` in Kafka, with `GET /v1/dlq`, `POST /v1/dlq/{id}/replay`, and `POST /v1/dlq/{id}/discard`.

---

## Running the Full Stack

```bash
docker compose up -d --build
```

Services started: **PostgreSQL** (`:5432`), **Redpanda/Kafka** (`:9092`), **Redis** (`:6379`), **REST API** (`:8080`), **gRPC** (`:9090`), **Prometheus** (`:9091`), and **Grafana** (`:3000`, anonymous viewer with provisioned dashboard).

```bash
# 1. Seed accounts and inventory
curl -XPOST localhost:8080/v1/accounts -d '{"id":"alice","currency":"USD","opening":100000}'
curl -XPOST localhost:8080/v1/accounts -d '{"id":"merchant","currency":"USD","opening":0}'
curl -XPOST localhost:8080/v1/inventory/items -d '{"sku":"SKU-1","name":"Tally Hoodie","total":10}'

# 2. Run an orchestrated checkout saga (Reserve -> Fraud + Authorize -> Capture -> Commit)
curl -XPOST localhost:8080/v1/orders -d '{
  "idempotency_key":"ord-1","customer_account_id":"alice","merchant_account_id":"merchant",
  "sku":"SKU-1","quantity":2,"amount":5000,"currency":"USD","reservation_ttl_seconds":60
}'

# 3. Pre-check fraud risk without moving funds
curl -XPOST localhost:8080/v1/fraud/evaluate -d '{
  "idempotency_key":"eval-1","from_account_id":"alice","to_account_id":"merchant",
  "amount":95000,"metadata":{"payment_method":"crypto","category":"gift_cards"}
}'

# 4. Inspect DLQ, Prometheus metrics, and Kafka events
curl localhost:8080/v1/dlq?status=pending
curl localhost:8080/metrics
docker compose --profile tools up consumer

# 5. Concurrent load test (asserts money conservation)
go run ./cmd/loadtest -accounts 50 -workers 32 -duration 10s
```

### Running Tests
```bash
go test -race ./...                  # unit + concurrency + fuzz + conformance tests (no Docker needed)
go test -tags=integration ./...      # PostgreSQL + Testcontainers integration suite (requires Docker)
```

---

## Project Layout

```text
./                          package ledger: double-entry core, holds, MemStore, and proofs
fraud/                      real-time fraud detection engine (12 rules, sliding-window velocity, scoring)
fraud-detection/            exploratory ML & feature-engineering notebooks driving fraud heuristics
inventory/                  stock management with TTL reservations, FOR UPDATE SKIP LOCKED expiry & outbox
order/                      orchestrated checkout saga, persisted state machine, compensations & recovery
ledgertest/                 store-agnostic conformance suite
postgres/                   PostgreSQL Store (FOR UPDATE + transactional outbox) & integration tests
internal/outbox/            Kafka outbox relay (FOR UPDATE SKIP LOCKED, at-least-once)
internal/consumer/          idempotent event processor (processed_events, backoff retries, DLQ + replay)
internal/redislock/         Redis SET NX PX + Lua distributed lock (with in-memory fallback)
internal/transport/rest/    REST API over ledger, fraud, DLQ, inventory, and order saga
internal/transport/grpcsvc/ gRPC API (proto-generated) over the ledger Service
internal/metrics/           Prometheus instrumentation (HTTP, gRPC, outbox, fraud, consumer, inventory, orders)
migrations/                 PostgreSQL schema (0001..0008, embedded & tracked in schema_migrations)
cmd/server/                 production service binary (REST + gRPC + outbox relay + expiry sweeper + recovery)
cmd/consumer/               Kafka consumer with durable processed_events & .dlq routing
cmd/loadtest/               concurrent load generator asserting money conservation
cmd/ledger/                 in-memory library demo
```

---

## Execution Plan & Milestones

### Completed
- [x] **Phase 1 — Payment Core (`ledger` + `fraud`)** (`v0.1.0`–`v0.3.0`): Double-entry ledger, idempotent transfers & multi-leg postings, authorization holds, PostgreSQL `Store` + `ledgertest`, transactional outbox + Kafka relay, Prometheus/Grafana, and real-time `fraud/` engine on REST & gRPC.
- [x] **Phase 2 — Idempotent Consumers & DLQ** (`v0.4.0`): Durable `processed_events` and `dlq_events` tables (`migrations/0006_consumer_dlq.sql`), exponential-backoff retry processor (`internal/consumer/`), Kafka `.dlq` topic, and REST `/v1/dlq` inspection/replay/discard endpoints.
- [x] **Phase 3 — Inventory Service** (`v0.5.0`): Stock management (`inventory/`, `migrations/0007_inventory.sql`) with TTL reservations, `FOR UPDATE` oversell prevention, `FOR UPDATE SKIP LOCKED` background expiry sweeper, `stock.*` outbox events, and `/v1/inventory/...` REST API.
- [x] **Phase 4 — Order Service, Saga Orchestrator & Redis** (`v0.6.0`): Persisted saga state machine (`order/`, `migrations/0008_orders_saga.sql`) with Redis distributed locks (`internal/redislock/` + Compose `redis:7-alpine`), startup crash recovery (`ResumeInFlight`), full compensations, and `/v1/orders` REST API.

### Completed (Phases 5–10)
- [x] **Phase 5 — API Gateway, SteadyFlow Rate Limiting & Notification Service** (`v0.7.0`):
  - **SteadyFlow Rate Limiter** (`internal/steadyflow/`, adapted from [`Kevin-47/steady-flow`](https://github.com/Kevin-47/steady-flow)): Redis + Lua atomic **Token Bucket**, **Fixed Window**, and **Sliding Window** with automatic in-memory failover and `X-RateLimit-*` / `429` headers.
  - **API Gateway** (`internal/gateway/`, `cmd/gateway/` on `:8081`): Edge reverse proxy with API-key auth (`X-API-Key` / Bearer), SteadyFlow rate limiting, `X-Correlation-ID` propagation, and gateway-level `Idempotency-Key` enforcement.
  - **Notification Service** (`notification/`, `cmd/notifier/`, `migrations/0009_notifications.sql`): Idempotent Kafka consumer (`processed_events` + `.dlq`) dispatching HMAC-signed webhooks and email/SMS notifications on `order.*` events, exposed via `GET /v1/notifications`.
- [x] **Phase 6 — Observability, Reconciliation, Circuit Breakers & Schemas** (`v0.8.0`):
  - **OpenTelemetry** (`internal/tracing/`): W3C `TraceContext` propagation (`X-Trace-ID`, `traceparent`) across HTTP and Kafka headers.
  - **ClickHouse Analytics Sink** (`internal/analytics/`, `deploy/clickhouse/init.sql`): Best-effort scored-transaction sink guarded by a circuit breaker.
  - **Scheduled Ledger Reconciliation** (`reconcile/`, `migrations/0010_reconcile.sql`): Verifies zero-sum transfer entries, account invariants, and order-to-payment consistency (`POST /v1/reconcile/run`, `GET /v1/reconcile/runs`).
  - **Circuit Breakers & Schema Registry** (`internal/resilience/`, `internal/schema/`): `CLOSED → OPEN → HALF_OPEN` breaker with fallback + versioned `v1` event contracts (`GET /v1/schemas`).
- [x] **Phase 7 — Stripe Adapter, Jaeger Tracing, Grafana Ops & ML Sidecar** (`v0.9.0`):
  - **Stripe PaymentIntents Adapter** (`internal/payment/`): Real Stripe test-mode authorize/capture/void guarded by `resilience.CircuitBreaker` with sandbox fallback.
  - **Jaeger OTLP Tracing** (`docker-compose.yml`, `internal/tracing/`): OTLP HTTP exporter (`OTEL_EXPORTER_OTLP_ENDPOINT`) + Jaeger UI (`:16686`).
  - **Expanded Grafana Dashboard** (`deploy/grafana/provisioning/dashboards/platform_ops.json`): Panels for Fraud Block Rate, SteadyFlow 429 throttles, Order Saga outcomes, and Reconciliation mismatches.
  - **Python ML Fraud Sidecar** (`fraud-sidecar/`, `fraud/ml_client.go`): FastAPI scoring sidecar behind `resilience.CircuitBreaker` with automatic fallback to the 12 Go rules.
- [x] **Phase 8 — Ops Console, Kubernetes Helm & Chaos Testing** (`v1.0.0`):
  - **Ops Web Console** (`GET /console`): Live dark-mode UI for Order Saga checkout, Fraud pre-checks, DLQ replay, Reconciliation, Notifications, and Schema Registry.
  - **Kubernetes Helm Chart** (`deploy/helm/payments-platform-core/`): Production Deployment + Service manifests with liveness/readiness probes.
  - **Chaos Test Suite** (`scripts/chaos-test.ps1`): Proves SteadyFlow Redis→Memory failover and post-crash Order Saga recovery + Ledger Reconciliation.

- [x] **Phase 9 — Adaptive Rate Limiting, Fraud Review Queue & Stripe Webhooks** (`v1.1.0`):
  - **Adaptive SteadyFlow Feedback** (`internal/steadyflow/adaptive.go`): Dynamically tightens per-IP / per-key SteadyFlow limits when `fraud.Engine` detects `REVIEW` or `BLOCK` spikes.
  - **Fraud Review Queue & Retraining Loop** (`fraud/review.go`, `migrations/0011_phase9_10.sql`): Persists `fraud_assessments` in PostgreSQL, adds **Approve / Reject** buttons in `/console`, and exports labeled datasets via `GET /v1/fraud/dataset`.
  - **Stripe Webhook Receiver** (`internal/payment/webhook.go`, `POST /v1/webhooks/stripe`): Verifies `Stripe-Signature` HMAC headers, deduplicates on `event.id`, and processes async `payment_intent.*` / `charge.*` events.
- [x] **Phase 10 — Multi-Currency FX, Multi-Tenancy & Refunds/Disputes** (`v1.2.0`):
  - **Multi-Currency FX Settlement** (`fx/`): Atomic quoted FX conversion across two single-currency ledgers via FX clearing accounts (`GET /v1/fx/rates`, `POST /v1/fx/convert`).
  - **Multi-Tenant Isolation & RBAC** (`internal/tenant/`, `internal/gateway/`): `key:tenant_id` API-key RBAC mapping, `X-Tenant-ID` propagation, and `tenant_id` schema columns.
  - **Refunds & Chargeback Disputes** (`disputes/`): Post-capture reversals (`POST /v1/refunds`) and escrow-held disputes resolved as `won` (void) or `lost` (capture + payout) via `POST /v1/disputes` & `POST /v1/disputes/{id}/resolve`.

---

## Retention & Scope Notes

- **Retention (`migrations/0005_retention.sql`)**: Setting `PRUNE_INTERVAL` (e.g. `1h`) runs `ledger_prune(key_retention, outbox_retention)`, nulling old idempotency keys (never deleting ledger entries or active hold keys) and pruning published outbox rows.
- **Single-currency per transfer**: FX conversion is modeled as two transfers + a rate, not inside the storage primitive.

## License

MIT — see [LICENSE](LICENSE).
