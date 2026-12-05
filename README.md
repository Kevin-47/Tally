<!-- Author: kevingeorge -->
# payments-platform-core — Distributed Payments Ledger & Fraud Engine

[![CI](https://github.com/mkmbhs/ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/mkmbhs/ledger/actions/workflows/ci.yml)

**Author:** `kevingeorge`

**payments-platform-core** is a production-grade payments platform built around a **transactional double-entry ledger** and a **real-time fraud detection engine** in Go. It solves the hardest parts of moving money — **transactional correctness**, **safe retries**, **authorization holds** (`authorize → capture / void / expire`), **pre-execution fraud scoring**, and **transactional outbox event publishing** — and serves as the payment core for the full **payments-platform-core** distributed checkout architecture.

It is intentionally not a framework. It is a clear, tested core that shows how to
move money without ever creating it, destroying it, double-applying a request, or
spending funds that are already reserved.

```
make race     # go test -race ./...   the idempotency, concurrency + hold proofs
make run      # go run ./cmd/ledger   a tiny demo
```

The repo's thesis in one frame — concurrent load against the full stack, and the
exit condition is the books balancing:

![loadtest against the compose stack: thousands of concurrent transfers, ending in INVARIANT OK — money conserved](docs/loadtest.gif)

## The problem

Every wallet, payments, or settlement system has to answer the same questions:

- If a client retries after a timeout, does the money move twice?
- If two operations touch one account at once, can a balance be lost?
- When you *authorize* a payment (or place a bet, or pre-auth a card), how do you
  fence off the funds so they can't be spent twice before the capture lands?
- Does every movement balance, so the books always reconcile?

This repo answers those with the smallest amount of code that makes the answers
obvious and testable.

## Core concepts

**Double-entry.** Every transfer posts balanced `entries` that sum to zero: a
two-party transfer is one debit and one credit, and a **multi-leg posting** —
a fee split, a settlement, any balanced set of debits and credits — applies
atomically. Money is never created or destroyed; the books always balance.

**Integer money.** Amounts are `int64` minor units (e.g. cents). Never a float.

**Available vs. settled balance.** An account has a settled `Balance` and a `Held`
amount reserved by active holds. **`Available = Balance - Held`** is what can
actually be spent. A direct transfer can only spend *available* funds.

**Idempotency keys.** Authorize, capture, and transfer all carry an idempotency
key. The first request applies; any retry with the same key returns the original
result without applying it again. This is what makes the system safe to retry.

## Authorization holds (the payment lifecycle)

A hold reserves funds before deciding to move them — the primitive behind card
auth-then-capture, wallet reserve-then-settle, and placing then settling a wager.

```
Authorize ──> hold ACTIVE (funds reserved, Available drops, nothing moved)
                │
                ├─ Capture(amount ≤ held) ─> money moves; remainder released ─> CAPTURED
                ├─ Void                    ─> all funds released, nothing moved ─> VOIDED
                └─ (deadline passes)       ─> ExpireHolds releases the funds   ─> EXPIRED
```

- **Capture** can be partial: capturing 100 of a 300 hold moves 100 and returns
  the other 200 to available.
- **Void** is idempotent (voiding twice never double-releases).
- **Expiry** is deterministic (the clock is injectable) so stale reservations
  don't fence off funds forever.

`make run` walks the whole lifecycle — an idempotent replay applying once, then
authorize → partial capture with the remainder released:

![the demo: idempotent replay applies once; a 200 hold captures 120 and releases 80](docs/demo.gif)

## Atomicity lives in the Store

Business validation (positive amount, distinct accounts, key required) lives in
the `Service`; atomic, idempotent application lives behind the `Store` interface.

- `MemStore` — an in-memory reference implementation. A single mutex makes every
  operation serializable, so it is the simplest possible *specification* of
  correctness, and the concurrency tests run against it.
- PostgreSQL (the `postgres` package, schema in
  [`migrations/0001_init.sql`](migrations/0001_init.sql)) — a `UNIQUE` constraint
  on the idempotency key plus `SELECT ... FOR UPDATE` (in a deadlock-safe, sorted
  lock order) inside one transaction give the same guarantees at scale, and a
  deferred constraint trigger
  ([`migrations/0003_entries_must_balance.sql`](migrations/0003_entries_must_balance.sql))
  makes the database itself refuse a commit whose entries don't balance.

Both stores pass **the same conformance suite**, exported as the
[`ledgertest`](ledgertest/) package (26 scenarios: idempotent replay under
concurrency, conservation, multi-leg postings, the hold lifecycle, invariant
checks after every scenario). The MemStore run needs nothing but `go test ./...`; the PostgreSQL
run is the same suite against a real database via testcontainers
(`go test -tags=integration ./...`). Any other `ledger.Store` implementation
can import `ledgertest` and make the same claim — see
[`ledgertest/README.md`](ledgertest/README.md).

## What the tests prove

Run with the race detector (`make race`):

- **Idempotency under retries** — 200 concurrent retries of one key apply a
  transfer exactly once.
- **No lost updates / no double-spend** — 500 concurrent transfers conserve the
  total balance exactly.
- **Property-based fuzzing** — `FuzzTransfers` asserts three invariants on
  every randomized transfer sequence: money is conserved, each balance equals
  opening + its entries, and all entries net to zero. The seed corpus runs on
  every `go test`; `go test -fuzz FuzzTransfers` explores millions of inputs.
- **Multi-leg postings are all-or-nothing** — a fee split lands atomically, an
  n-leg replay applies once, concurrent n-leg postings over overlapping account
  sets conserve the total without deadlocking, and if one debited account of
  several lacks funds, no account moves at all.
- **The hold lifecycle** — reserve-without-moving, full and partial capture,
  void (and idempotent double-void), expiry, and that a direct transfer can never
  spend held funds.
- Validation across the board: insufficient funds, currency mismatch, unknown
  account, over-capture, capture-after-void, expired-hold, and idempotency
  conflicts.
- **Unbalanced writes are refused, twice** — every path that writes entries
  enforces the zero-sum check in code, and a deferred constraint trigger makes
  PostgreSQL itself refuse any commit whose entries don't sum to zero. The
  integration suite proves it with direct SQL that bypasses the application.
- **Account creation is idempotent** — re-creating an account identically is a
  no-op; a mismatched re-create is refused, so an existing balance is never
  silently reset.
- **Both stores pass one spec** — the [`ledgertest`](ledgertest/) conformance
  suite runs untagged against the in-memory reference and, behind the
  `integration` tag, against real PostgreSQL. The suite is importable, so the
  claim "passes conformance v1" is one any store implementation can earn — or
  fail.

~90% statement coverage on the core package; `go vet` and `gofmt` clean.

## Architecture

REST and gRPC are thin transports over one domain `Service`. A money move and its
event are written in the **same database transaction** (the outbox), so they can
never disagree. A separate relay drains the outbox to Kafka at-least-once, using
`FOR UPDATE SKIP LOCKED` so it stays correct even if it is split into its own
worker for horizontal scale.

```mermaid
flowchart LR
    client([Client])
    subgraph svc["ledger service"]
        rest["REST :8080"]
        grpc["gRPC :9090"]
        core["Service / domain core"]
        relay["Outbox relay"]
    end
    pg[("PostgreSQL<br/>accounts · entries<br/>holds · outbox")]
    kafka[["Kafka<br/>transfer.posted"]]
    consumer([Downstream consumer])
    prom["Prometheus /metrics"]

    client -->|HTTP| rest
    client -->|gRPC| grpc
    rest --> core
    grpc --> core
    core -->|"money move + event<br/>in one transaction"| pg
    relay -->|"FOR UPDATE SKIP LOCKED<br/>publish, then stamp"| pg
    relay -->|at-least-once| kafka
    kafka --> consumer
    svc -.->|scraped| prom
```

## Real-Time Fraud Detection Layer (`fraud/`)

Before any `Transfer`, `Post`, or `Authorize` moves money or reserves funds, `ledger.Service` enriches the request with live account balances, destination balance, and entry history, and runs it through the `fraud.Engine` (`0–100` risk score → `allow` / `review` / `block`):

- **Watchlists**: `blocklist_source` / `blocklist_destination` (immediate 100 block) and `allowlist` bypass.
- **Account Drain & Mule Heuristics**: detects draining $\ge 90\%$ of available balance (`account_drain`), with heightened risk when targeting a `0`-balance destination account.
- **Sliding-Window Velocity & Fan-Out**: tracks per-account transaction counts, cumulative volume, and distinct destination fan-out within a configurable window — **deduplicated on `IdempotencyKey`** so safe client retries never inflate velocity scores.
- **Structuring & Anomaly Detection**: detects repeated near-threshold transactions (`structuring`) and statistical spikes relative to an account's historical average (`amount_anomaly`), plus `new_account_high_value`.
- **Payment & Contextual Signals**: scores `high_risk_method`, `high_risk_category`, `geo_mismatch` (`Country` vs. `AccountCountry`), and `weekend_high_value`.
- **Explainable Decisions & Safe Rollout**: every blocked transaction returns `ErrFraudBlocked` (`403 fraud_blocked` over REST with full `Assessment` signals; `codes.PermissionDenied` over gRPC) before any DB write occurs. Supports `FRAUD_DRY_RUN=true` for shadow-mode scoring.
- **Pre-Check API & Metrics**: `POST /v1/fraud/evaluate` runs a dry-run risk assessment without moving funds, and Prometheus exports `ledger_fraud_evaluations_total`, `ledger_fraud_score`, and `ledger_fraud_rule_triggers_total`.

## Target Architecture — payments-platform-core

`payments-platform-core` extends this payment + fraud core into an event-driven, multi-service checkout platform:

```mermaid
flowchart TB
    client([Client]) --> gw["API Gateway<br/>Auth · SteadyFlow Rate Limiting · Idempotency-Key Check"]
    gw --> order["Order Service<br/>(Orchestrated Saga)"]
    gw --> inv["Inventory Service<br/>(TTL Reservations)"]
    gw --> pay["Payment Service — Core<br/>(Fraud Engine + Double-Entry Ledger)"]
    gw --> notif["Notification Service<br/>(Email / SMS / Webhook)"]

    order <--> kafka[["Kafka Event Backbone<br/>(Avro / JSON Schema Registry + DLQ)"]]
    inv <--> kafka
    pay <--> kafka
    notif <--> kafka

    order --- pg_o[("Order Postgres<br/>Saga State + Outbox")]
    inv --- pg_i[("Inventory Postgres<br/>Stock + TTL + Outbox")]
    pay --- pg_p[("Payments Core Postgres<br/>Accounts · Entries · Holds · Outbox")]
    inv --- redis[("Redis<br/>Distributed Locks & Cache")]

    order -.-> obs["OpenTelemetry → Grafana Tempo / Jaeger<br/>ClickHouse + Prometheus + Grafana"]
    pay -.-> obs
```

### Orchestrated Saga & State Machine

An orchestrator in the **Order Service** drives the distributed transaction (easier to reason about, debug, and trace than pure choreography):

- **Happy Path**: `OrderCreated` → `StockReserved` → `PaymentAuthorized` *(fraud check passes)* → `PaymentCaptured` → `OrderConfirmed` → `NotificationSent`
- **Persisted State Machine**: `PENDING → RESERVED → AUTHORIZED → CONFIRMED` (or `COMPENSATING → CANCELLED`), persisted in PostgreSQL so in-flight sagas survive crashes and resume on restart.
- **Compensations**:
  - **Fraud check rejects**: release stock, mark order `REJECTED`.
  - **Authorization fails or times out**: release stock, mark order `PAYMENT_FAILED`.
  - **Capture fails after authorization**: void the authorization hold, release stock.
  - **Stock unavailable**: cancel order immediately (nothing to refund).

### The "Advanced" Layer

1. **Transactional Outbox Pattern**: State changes and domain events are written in the same DB transaction, drained to Kafka by a `FOR UPDATE SKIP LOCKED` relay (eliminating dual-write bugs).
2. **Idempotent Consumers**: `processed_events` table per consumer + idempotency keys on all payment APIs so at-least-once delivery is safe under retries.
3. **Inventory Reservations with TTL**: Stock reserved with an expiry (`SELECT ... FOR UPDATE SKIP LOCKED` / optimistic locking) so abandoned checkouts release stock automatically.
4. **Retries, Backoff & Dead-Letter Topics**: Exponential-backoff retry topics + DLQ with a replay endpoint/tool.
5. **Timeouts & Circuit Breakers**: Resilience4j around external payment provider calls (e.g., Stripe) with a fallback path.
6. **Distributed Tracing**: OpenTelemetry `trace_id` propagated across HTTP and Kafka hops into Grafana Tempo / Jaeger, paired with ClickHouse analytics.
7. **Ledger Reconciliation Job**: Scheduled job verifying ledger `entries` against order and payment states and flagging any mismatches.
8. **Contract & Schema Management**: Versioned events using Avro / JSON Schema with a Schema Registry.

## Execution Plan & Roadmap

- [x] **Phase 1 — Payment Core (`ledger` + `fraud`)**: Double-entry ledger, idempotent transfers & multi-leg postings, authorization holds (`authorize → capture / void / expire`), PostgreSQL `Store` + `ledgertest` conformance suite, transactional outbox + Kafka relay, Prometheus/Grafana, and real-time `fraud/` engine integrated into REST/gRPC.
- [x] **Phase 2 — Idempotent Consumers & DLQ**: Durable `processed_events` and `dlq_events` tables (`migrations/0006_consumer_dlq.sql`), exponential-backoff retry processor (`internal/consumer/`), Kafka `.dlq` publishing, and REST inspection/replay/discard endpoints (`/v1/dlq`, `/v1/dlq/{id}/replay`, `/v1/dlq/{id}/discard`).
- [x] **Phase 3 — Inventory Service**: Postgres-backed stock management (`inventory/`, `migrations/0007_inventory.sql`) with TTL reservations, `SELECT ... FOR UPDATE` oversell prevention, `FOR UPDATE SKIP LOCKED` background expiry sweeper, transactional outbox events (`stock.*`), and REST API (`/v1/inventory/...`).
- [x] **Phase 4 — Order Service & Saga Orchestrator**: Persisted saga state machine (`order/`, `migrations/0008_orders_saga.sql`: `PENDING → RESERVED → AUTHORIZED → CONFIRMED / COMPENSATING → CANCELLED / REJECTED / PAYMENT_FAILED`) with Redis distributed locks (`internal/redislock/`), crash-recovery (`ResumeInFlight`), compensation handlers, and REST API (`/v1/orders`).
- [ ] **Phase 5 — API Gateway & Notification Service**: Auth, SteadyFlow rate limiting, gateway idempotency-key enforcement, and email/SMS/webhook notifications.
- [ ] **Phase 6 — Observability, Reconciliation & Schemas**: OpenTelemetry end-to-end tracing (HTTP + Kafka), ClickHouse analytics, scheduled ledger reconciliation job, Resilience4j circuit breakers, and Schema Registry contracts.

## Running the full stack

```
docker compose up --build
```

brings up the service plus Postgres, Kafka (redpanda), Prometheus, and Grafana.
The app waits for its dependencies to be healthy, applies migrations, and serves
REST on `:8080` and gRPC on `:9090`.

```bash
# REST
curl -XPOST localhost:8080/v1/accounts  -d '{"id":"alice","currency":"USD","opening":1000}'
curl -XPOST localhost:8080/v1/accounts  -d '{"id":"bob","currency":"USD","opening":0}'
curl -XPOST localhost:8080/v1/transfers -d '{"idempotency_key":"k1","from_account_id":"alice","to_account_id":"bob","amount":250}'
curl localhost:8080/v1/accounts/alice            # balance now 750

# a multi-leg posting: one debit funds several credits atomically (fee split)
curl -XPOST localhost:8080/v1/accounts  -d '{"id":"fees","currency":"USD","opening":0}'
curl -XPOST localhost:8080/v1/postings -d '{"idempotency_key":"k2","postings":[
  {"account_id":"alice","amount":-100},{"account_id":"bob","amount":97},{"account_id":"fees","amount":3}]}'
curl localhost:8080/metrics                        # Prometheus metrics

# gRPC (reflection is enabled)
grpcurl -plaintext -d '{"id":"alice"}' localhost:9090 ledger.v1.LedgerService/GetAccount

# the transfer.posted event lands on Kafka:
docker compose exec redpanda rpk topic consume ledger.transfers --num 1

# watch events with the example consumer (joins the compose network):
docker compose --profile tools up consumer

# drive concurrent load and check the money-conservation invariant:
go run ./cmd/loadtest -accounts 50 -workers 32 -duration 10s
```

Prometheus is at `:9091`. Grafana (anonymous) at `:3000` opens with a
provisioned **Ledger** dashboard — money movements per second, request latency
p99, and the outbox relay's backlog and lag — wired to the metrics the server
already exports. No clicking required; the dashboard ships in
[`deploy/grafana/provisioning`](deploy/grafana/provisioning).

## Layout

```
./                      package ledger: domain + the in-memory reference Store, and all the proofs
fraud/                  real-time fraud detection engine (rules, sliding-window velocity, scoring)
inventory/              stock management with TTL reservations, FOR UPDATE SKIP LOCKED expiry, and outbox events
order/                  orchestrated checkout saga, persisted state machine, compensations, and crash recovery
internal/redislock/     Redis SET NX PX + Lua distributed lock (with in-memory fallback)
fraud-detection/        exploratory ML & feature-engineering notebooks driving the fraud heuristics
ledgertest/             the store-agnostic conformance suite — import it to test your own Store
postgres/               PostgreSQL Store (pgx, FOR UPDATE) + transactional outbox writes + integration tests
internal/outbox/        the Kafka relay (FOR UPDATE SKIP LOCKED, at-least-once)
internal/consumer/      idempotent event processor (processed_events, exponential backoff, DLQ + replay)
internal/transport/rest/    REST API over the Service
internal/transport/grpcsvc/ gRPC API (proto-generated) over the Service
internal/metrics/       Prometheus instrumentation (HTTP middleware + gRPC interceptor)
proto/ledger/v1/        the gRPC contract
migrations/             PostgreSQL schema (embedded; applied on startup)
cmd/server/             the service: REST + gRPC + metrics + outbox relay, graceful shutdown
cmd/consumer/           an example Kafka consumer that prints transfer.posted events
cmd/loadtest/           a concurrent load generator that also asserts money is conserved
cmd/ledger/             a tiny library demo
Dockerfile · docker-compose.yml · deploy/   the runnable stack
```

Integration tests are behind a build tag, so the default `go test ./...` needs no
database; run them with `go test -tags=integration ./...` (requires Docker).

## Retention: after a year in production

Idempotency keys and published outbox rows would otherwise accumulate forever.
`SELECT * FROM ledger_prune('30 days', '7 days')`
([`migrations/0005_retention.sql`](migrations/0005_retention.sql)) applies the
retention policy:

- **Idempotency keys** older than the window are **set to NULL** — the rows
  stay. Ledger rows (transfers, entries, holds) are never deleted; history and
  reconciliation are untouched. Keys of **active holds are never pruned**: a
  live obligation stays replayable until it settles.
- **Published outbox rows** older than their window are deleted. **Unpublished
  rows are never touched**, however old — an undelivered event survives until
  the relay ships it.

The server runs this on an opt-in ticker: set `PRUNE_INTERVAL` (e.g. `1h`).
`KEY_RETENTION` defaults to `720h` — 30 days, a conservative multiple of the
field (Stripe expires keys after 24 hours, Adyen after about 7 days) — and
`OUTBOX_RETENTION` to `168h` (7 days). Left unset, nothing is pruned; the demo
compose stack keeps full history.

**The contract:** a retry that arrives after its key was pruned is a **new
operation — a duplicate**. Retention must exceed the longest possible client
retry horizon, and no client may retry a request older than the window. Every
real payments ledger lives with this edge; the integration suite pins it
(`TestPG_Prune_Retention`) rather than pretending otherwise.

## Limitations

Scope decisions, stated as such:

- **One currency per transfer.** Both accounts must carry the same currency;
  there is no FX inside the ledger. Converting money is a business workflow
  (two transfers and a rate), not a storage primitive.
- **Captures are two-legged.** Multi-leg postings cover fee splits and
  settlements, but capturing a hold always settles source-to-destination:
  multi-credit capture would need a proration policy with no pedagogical
  payoff here.
- **No authentication or multi-tenancy.** The REST and gRPC APIs are reference
  transports for the domain service; put them behind your own gateway.
- **The Kafka consumer is reference-grade.** It shows at-least-once consumption
  with dedupe on the event id; it is not a consumer framework.

## Prior art & positioning

Why not just use an existing system? Depending on what you need, do:

- [TigerBeetle](https://github.com/tigerbeetle/tigerbeetle) enforces these same
  invariants — double-entry, idempotent transfers, two-phase holds — inside a
  purpose-built distributed database, and adds a level of testing rigor
  (deterministic simulation across a replicated cluster) no application-layer
  ledger matches. It is the right call when you need extreme throughput and are
  ready to operate a replicated Zig cluster with its own client protocol. It is
  not something you read to learn how a ledger works.
- [Formance](https://github.com/formancehq/ledger),
  [Blnk](https://github.com/blnkfinance/blnk), and
  [Midaz](https://github.com/LerianStudio/midaz) ship these invariants as
  products: platforms with consoles, SDKs, and multi-leg postings (Formance
  and Midaz each with a posting DSL).
- [pgledger](https://github.com/pgr0ss/pgledger) is the closest relative — a
  readable, pure-PostgreSQL ledger that makes the opposite bet: all logic lives
  in PL/pgSQL functions with a single implementation (and no idempotency keys
  or holds). Worth reading side by side with this repo for the
  where-should-invariants-live argument.

This repo exists for the remaining job: **the patterns, readable in one
sitting, inside the PostgreSQL you already run** — with the correctness claims
expressed as tests you can execute (and a [conformance suite](ledgertest/) you
can point at your own store) rather than as documentation you have to trust.

## Milestones

- [x] **M1** — double-entry core, idempotent transfers, concurrency- and fuzz-proven.
- [x] **Holds** — authorize / capture / void / expire, with available-balance semantics.
- [x] **M2** — PostgreSQL `Store` (`FOR UPDATE` + unique idempotency key) + testcontainers integration tests.
- [x] **M3** — transactional outbox publishing `transfer.posted` events to Kafka (at-least-once relay).
- [x] **M4** — REST + gRPC APIs, Prometheus metrics, Docker Compose (distroless image).
- [x] **v0.1.0** — invariant enforcement on every write path with a database
  backstop, idempotent account creation, importable core, and the
  [`ledgertest`](ledgertest/) conformance suite.
- [x] **v0.2.0** — multi-leg (n:n) postings, idempotency-key retention with the
  retry contract stated, outbox observability, and the provisioned dashboard.
- [x] **v0.3.0** — real-time fraud detection layer (`fraud/`) integrated with
  `ledger.Service`, REST (`/v1/fraud/evaluate`, `403 fraud_blocked`), gRPC, and Prometheus.
- [x] **v0.4.0** — idempotent Kafka consumer (`internal/consumer/`) with durable
  `processed_events`, exponential-backoff retries, DLQ persistence + `.dlq` topic, and REST replay/discard endpoints.
- [x] **v0.5.0** — inventory service (`inventory/`) with TTL reservations, concurrent oversell prevention, background expiry sweeper, `stock.*` outbox events, and REST endpoints.
- [x] **v0.6.0** — orchestrated order saga (`order/`), Redis distributed locks (`internal/redislock/` + Compose `redis:7-alpine`), persisted state machine & crash recovery, and `/v1/orders` REST API.

## License

MIT — see [LICENSE](LICENSE).
