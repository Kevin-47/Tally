<div align="center">

<img src="https://capsule-render.vercel.app/api?type=waving&height=200&color=0:0f172a,100:1e293b&text=Tally&fontSize=70&fontColor=ffffff&desc=A%20Payments%20Platform%20with%20Real-Time%20Fraud%20Intelligence&descAlignY=80&descSize=17&animation=fadeIn" alt="Tally Banner" />

```
████████╗ █████╗ ██╗     ██╗  ██╗   ██╗
╚══██╔══╝██╔══██╗██║     ██║  ╚██╗ ██╔╝
   ██║   ███████║██║     ██║   ╚████╔╝
   ██║   ██╔══██║██║     ██║    ╚██╔╝
   ██║   ██║  ██║███████╗███████╗██║
   ╚═╝   ╚═╝  ╚═╝╚══════╝╚══════╝╚═╝
```

### *Money moves in real time. So should the systems that protect it.*

[![Java](https://img.shields.io/badge/Java-21-ED8B00?style=for-the-badge&logo=openjdk&logoColor=white)](https://openjdk.org/projects/jdk/21/)
[![Spring Boot](https://img.shields.io/badge/Spring_Boot-3.x-6DB33F?style=for-the-badge&logo=spring-boot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Kafka](https://img.shields.io/badge/Apache_Kafka-Streams-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)](https://kafka.apache.org/documentation/streams/)
[![Redis](https://img.shields.io/badge/Redis-DC382D?style=for-the-badge&logo=redis&logoColor=white)](https://redis.io/)
[![Postgres](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![ClickHouse](https://img.shields.io/badge/ClickHouse-FFCC01?style=for-the-badge&logo=clickhouse&logoColor=black)](https://clickhouse.com/)
[![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)
[![Stripe](https://img.shields.io/badge/Stripe-635BFF?style=for-the-badge&logo=stripe&logoColor=white)](https://stripe.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-007EC6?style=for-the-badge)](LICENSE)

</div>

<br>

<div align="center">

**[ What is Tally ](#what-is-tally)** &nbsp;•&nbsp;
**[ Architecture ](#system-architecture)** &nbsp;•&nbsp;
**[ Transaction Lifecycle ](#transaction-lifecycle)** &nbsp;•&nbsp;
**[ Core Modules ](#core-modules)** &nbsp;•&nbsp;
**[ Tech Stack ](#tech-stack)** &nbsp;•&nbsp;
**[ Data Model ](#data-model-core-tables)** &nbsp;•&nbsp;
**[ Getting Started ](#getting-started)** &nbsp;•&nbsp;
**[ Roadmap ](#roadmap)**

</div>

---

## What is Tally

Most portfolio "payment" projects stop at *call the Stripe API, show a success page.* **Tally** starts where that ends.

It's a payments platform built around a real double-entry ledger, a transaction pipeline that scores every payment for fraud **before** it settles, an in-house distributed rate limiter guarding every public endpoint, and a live operational dashboard — the same shape of system a real payments company runs in production, scoped down to something one engineer can build and defend in an interview.

Tally exists to answer one question convincingly:

> **"What actually happens between a customer clicking Pay and the money settling?"**

Every module in this repo is an answer to a specific slice of that question.

<div align="center">

| If you clicked Pay and... | Tally's answer |
|---|---|
| ...the card issuer needs a decision in milliseconds | a Kafka Streams pipeline scores the transaction against live behavioral windows |
| ...the transaction looks suspicious but not certainly fraudulent | it's held in a review queue instead of being silently blocked |
| ...a bot starts hammering the checkout endpoint | **SteadyFlow**, a custom distributed rate limiter, throttles it before it reaches business logic |
| ...you want to know your money actually balances | a double-entry ledger, not a single `balance` column, is the source of truth |
| ...someone needs to see what's happening *right now* | a live dashboard shows throughput, fraud rate, and queue depth in real time |

</div>

---

## System Architecture

```mermaid
graph TB
    subgraph Client
        UI[Checkout UI] -->|Stripe.js / Checkout Session| SP[Stripe]
    end

    subgraph "Edge"
        SP -->|webhook: payment_intent.succeeded| GW[API Gateway]
        UI -->|REST calls| GW
        GW -->|every request| RL[SteadyFlow Rate Limiter]
        RL -->|429 if denied| UI
    end

    subgraph "Core Services"
        GW --> LEDGER[Ledger Service<br/>double-entry accounts]
        GW --> TXN[Transaction Service]
        TXN -->|publish| K1[(Kafka: transactions)]
    end

    subgraph "Stream Processing — The Brain"
        K1 --> FD[Fraud Detector<br/>Kafka Streams]
        FD -->|stateless rules| FD
        FD -->|windowed velocity / geo checks| STATE[(State Store)]
        FD -->|feature vector| ML[ML Scorer<br/>ONNX / FastAPI sidecar]
        ML -->|fraud_score| FD
        FD -->|score < threshold| K2[(Kafka: transactions-cleared)]
        FD -->|score in review band| K3[(Kafka: fraud-review-queue)]
        FD -->|score > threshold| K4[(Kafka: fraud-alerts)]
    end

    K2 --> LEDGER
    K3 --> REVIEW[Review Console<br/>analyst approve/reject]
    REVIEW -->|labeled outcome| RETRAIN[(Feedback Store<br/>retraining set)]
    K4 --> ALERT[Alert Service]
    ALERT -->|WebSocket/STOMP| DASH[Live Dashboard]

    LEDGER --> PG[(PostgreSQL<br/>ledger of record)]
    K2 --> CH[(ClickHouse<br/>analytics store)]
    K4 --> CH
    CH --> DASH
    RL --> REDIS[(Redis<br/>shared rate-limit state)]
```

**Why this shape, not a simpler one:** a payment either clears, needs a human to look at it, or gets blocked — those are three distinct downstream paths, not one boolean. Modeling "maybe fraud" as its own state, rather than force-fitting it into allow/deny, is the single most important design decision in this system, and it's the first thing worth explaining in an interview.

---

## Transaction Lifecycle

The architecture diagram above shows the *services*. This one shows the *journey* — what a single request actually experiences, end to end, including the two places it can be turned away.

```mermaid
sequenceDiagram
    autonumber
    participant U as Checkout UI
    participant RL as SteadyFlow
    participant TX as Transaction Service
    participant FD as Fraud Detector
    participant ML as ML Scorer
    participant L as Ledger Service
    participant D as Dashboard

    U->>RL: POST /api/transactions
    alt over the limit
        RL-->>U: 429 Too Many Requests
    else allowed
        RL->>TX: forward request
        TX->>TX: create transaction (idempotency check)
        TX-->>U: 202 Accepted (transaction id)
        TX->>FD: publish to Kafka: transactions

        FD->>FD: run stateless + windowed rules
        FD->>ML: request fraud_score (feature vector)
        alt ML scorer reachable
            ML-->>FD: fraud_score
        else ML scorer down
            FD->>FD: fail open — fall back to rules-only
        end

        alt score < clear threshold
            FD->>L: publish to transactions-cleared
            L->>L: write double-entry ledger rows
            L-->>D: update live metrics
        else score in review band
            FD->>D: publish to fraud-review-queue
            Note over D: analyst resolves manually
        else score > block threshold
            FD->>D: publish to fraud-alerts (WebSocket push)
        end
    end
```

Two failure paths are deliberately visible here rather than hidden in prose: a **rate-limit denial** (step 2, before the request ever reaches business logic) and an **ML scorer outage** (fails open to rules-only, never blocks all payments). Both are standard "what happens when X is down" interview follow-ups, and the diagram already has the answer.

### Transaction state machine

A transaction only ever lives in one of three states — this is what keeps "maybe fraud" from collapsing back into a boolean allow/deny.

```mermaid
stateDiagram-v2
    [*] --> PENDING_REVIEW: score in review band
    [*] --> CLEARED: score < threshold
    [*] --> BLOCKED: score > threshold

    PENDING_REVIEW --> CLEARED: analyst approves
    PENDING_REVIEW --> BLOCKED: analyst rejects

    CLEARED --> [*]: ledger entries written
    BLOCKED --> [*]: no funds moved

    note right of PENDING_REVIEW
        Analyst decision is written
        to the feedback store as a
        label — this becomes the
        retraining dataset.
    end note
```

### SteadyFlow — request-path detail

Every single request, fraud-scored or not, passes through the rate limiter first. Here's what happens inside that one gate:

```mermaid
flowchart LR
    REQ[Incoming request] --> KEY[Resolve limit key<br/>route + user/IP]
    KEY --> ALG{Which algorithm<br/>for this route?}
    ALG -->|/payments| SW[Sliding Window]
    ALG -->|default| TB[Token Bucket]
    ALG -->|quota routes| FW[Fixed Window]
    ALG -->|ledger writer| LB[Leaky Bucket]

    SW & TB & FW & LB --> LUA[Redis: atomic Lua check]
    LUA -->|Redis reachable| DECIDE{Allowed?}
    LUA -->|Redis unreachable| MEM[In-memory<br/>per-instance fallback]
    MEM --> DECIDE

    DECIDE -->|yes| PASS[Forward to service]
    DECIDE -->|no| DENY[429 + Retry-After]

    PASS -.->|trace| TRACE[(X-Correlation-ID<br/>X-Trace-ID / X-Span-ID)]
    DENY -.->|trace| TRACE
```

The in-memory fallback path is what keeps SteadyFlow from becoming a single point of failure: Redis being unreachable degrades enforcement to per-instance limiting rather than removing it, and reconciles silently the moment Redis comes back.

### ML lifecycle — training to feedback loop

The fraud pipeline scores in real time, but the model behind it is a closed loop, not a one-off script:

```mermaid
flowchart LR
    subgraph Offline
        HIST[(Historical<br/>transactions)] --> SMOTE[SMOTE +<br/>class weighting]
        SMOTE --> TRAIN[Train: scikit-learn /<br/>XGBoost / Keras]
        TRAIN --> EVAL[Evaluate:<br/>precision / recall / F1]
        EVAL --> EXPORT[Export to ONNX]
    end

    subgraph Online
        EXPORT --> SERVE[ONNX Runtime<br/>embedded or FastAPI sidecar]
        SERVE --> SCORE[Fraud Detector<br/>scores live traffic]
        SCORE --> REVIEW[Review Console]
        REVIEW --> LABEL[(Feedback Store)]
    end

    LABEL -.->|next retraining cycle| HIST
```

---

## Core Modules

### 1. Ledger & Payments Core
The system of record. Every transaction is two ledger entries — a debit and a credit — never a single mutable balance. That's what lets Tally answer "does the money balance?" with a query instead of a hope.

- **Stripe Checkout / Payment Intents** integration for the actual money movement (test-mode cards, 3D Secure challenge flow, webhook-driven settlement confirmation)
- Idempotent transaction creation — a retried request never double-books a ledger entry
- Account model: `users`, `accounts`, `ledger_entries` (immutable, append-only), `transactions` (mutable status wrapper around a set of entries)
- Reconciliation job that verifies `SUM(debits) == SUM(credits)` per transaction and flags drift

### 2. Fraud Detection Engine (Kafka Streams)
The pipeline that decides, in near real time, whether a transaction clears, waits for review, or gets blocked.

**Stateless rules** — cheap, deterministic, first pass:
```java
// High-value single transaction
transactions.filter((key, tx) -> tx.getAmount() > HIGH_VALUE_THRESHOLD)
```

**Stateful, windowed rules** — this is where Kafka Streams' state stores do the real work:
```java
// Velocity check: more than N transactions per card in a rolling window
transactions
    .groupByKey()
    .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(1), Duration.ofSeconds(5)))
    .count()
    .toStream()
    .filter((windowedKey, count) -> count > VELOCITY_THRESHOLD)
```

| Rule | What it catches |
|---|---|
| **Velocity check** | More than N transactions per card within a rolling window |
| **Multi-device / multi-channel burst** | Two or more movements from different ATMs / merchants / devices within a short window |
| **Geo-velocity** | Card used in two distant locations faster than physically possible |
| **High-value online anomaly** | Online transactions exceeding a defined amount, weighted by the account's historical spending pattern |

Implemented against the **Kafka Streams DSL** for the aggregation pipeline, with a **Processor API** variant included for the multi-condition topology — worth knowing both, since the DSL can't express arbitrarily custom state access as cleanly as the Processor API can.

### 3. ML Scoring Layer
Rules catch known patterns. A model catches the subtle combinations no one thought to hard-code.

- Trained offline on a realistically imbalanced dataset (fraud is ~0.1–0.2% of transactions) using **SMOTE** and class weighting to avoid the model collapsing to "always predict legitimate"
- Evaluated on **precision / recall / F1**, never plain accuracy — a 99.8%-accurate model that never flags fraud is worthless
- Exported to **ONNX** so training (Python / scikit-learn / XGBoost or a small Keras DNN) and serving (JVM) don't have to share a runtime
- Served either via ONNX Runtime embedded directly in the Kafka Streams app, or a lightweight FastAPI sidecar called synchronously per transaction — the sidecar is easier to iterate on, since models can be swapped without redeploying the stream processor
- **Fails open, not closed**: if the scorer is unreachable, transactions fall back to rules-only rather than blocking all payments — a system design detail worth stating explicitly, since "what happens when your ML service is down" is a near-guaranteed interview follow-up

### 4. Human-in-the-Loop Review Queue
Flagged-but-uncertain transactions aren't silently auto-rejected — they're held, and a reviewer (or a customer confirmation flow, mirroring an SMS-style "was this you?" challenge) resolves them.

- Transactions land in one of three states: `CLEARED`, `PENDING_REVIEW`, `BLOCKED`
- The reviewer's decision is captured as a label and written to a **feedback store** — this closes the loop and becomes the retraining dataset, which is the detail that shows an understanding of the full ML lifecycle rather than a one-off training script

### 5. SteadyFlow — Distributed Rate Limiting
Every public endpoint in Tally sits behind **SteadyFlow**, a rate limiter built from scratch rather than borrowed off the shelf, because a payments platform that can't defend its own checkout endpoint from abuse doesn't have a complete story.

- Four algorithms available per-route: **Token Bucket** (default — absorbs bursts gracefully), **Sliding Window** (strict per-second enforcement on sensitive endpoints like `/payments`), **Fixed Window** (cheap per-minute/hour quotas), **Leaky Bucket** (constant-rate protection in front of the ledger writer)
- **Redis-backed, atomic via Lua** — a single round-trip per check, no CAS retries needed, since Redis executes the script single-threaded
- **Automatic in-memory failover**: if Redis is unreachable, SteadyFlow degrades to per-instance in-memory limiting rather than failing open entirely, and recovers silently when Redis returns
- Dynamic, hot-reloadable config: per-key, wildcard-pattern, and global defaults — no restart needed to tighten limits on an endpoint mid-incident
- Every request carries `X-Correlation-ID` / `X-Trace-ID` / `X-Span-ID`, so a rate-limit denial, a fraud flag, and a ledger write for the *same request* can all be traced back together across services

```bash
curl -X POST http://localhost:8080/api/ratelimit/check \
  -H "Content-Type: application/json" \
  -d '{"key": "endpoint:/payments:user:42", "tokens": 1}'
# → {"key": "...", "allowed": true}
```

### 6. Observability & Dashboard
- **ClickHouse** as the analytics store for scored transactions — columnar storage, because every dashboard query here is an aggregate-over-time (fraud rate per hour, top merchants by flag count, p95 alert latency)
- **Grafana** panels: live throughput, fraud rate trend, review-queue depth, rate-limiter allow/deny ratio
- **WebSocket/STOMP** push from the alert service straight to a live console — sub-second latency from detection to visibility
- Correlation IDs propagate end-to-end, so a single transaction can be traced through the gateway, the rate limiter, the fraud pipeline, and the ledger write in one query

---

## Tech Stack

<div align="center">

| Layer | Technology | Role in Tally |
|:---|:---|:---|
| **Core services** | Java 21 · Spring Boot 3 | Records, pattern `switch`, virtual threads for I/O-bound handlers |
| **Payments** | Stripe Checkout / Payment Intents API | Real money-movement rails without reinventing PCI-scope handling |
| **Streaming** | Apache Kafka · Kafka Streams (DSL + Processor API) | Exactly-once semantics, windowed stateful processing |
| **Rate limiting** | SteadyFlow (custom, Redis + Lua) | Distributed, atomic, self-healing |
| **Ledger store** | PostgreSQL | ACID guarantees for the system of record |
| **Analytics store** | ClickHouse | Columnar, built for time-windowed aggregation at scale |
| **ML** | scikit-learn / Keras → ONNX · FastAPI sidecar | Training/serving decoupled from the JVM |
| **Dashboards** | Grafana + a lightweight WebSocket console | Live and historical views in one place |
| **Infra** | Docker Compose (local) · Kubernetes-ready | Horizontal scaling story for every stateless service |

</div>

---

## Data Model (core tables)

```sql
-- Immutable, append-only. Never UPDATE a ledger_entry.
CREATE TABLE ledger_entries (
    id            BIGSERIAL PRIMARY KEY,
    transaction_id UUID NOT NULL,
    account_id    BIGINT NOT NULL REFERENCES accounts(id),
    direction     VARCHAR(6) NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount_cents  BIGINT NOT NULL CHECK (amount_cents > 0),
    currency      CHAR(3) NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE transactions (
    id            UUID PRIMARY KEY,
    idempotency_key VARCHAR(128) UNIQUE NOT NULL,
    status        VARCHAR(20) NOT NULL, -- CLEARED | PENDING_REVIEW | BLOCKED
    fraud_score   REAL,
    stripe_payment_intent_id VARCHAR(64),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at   TIMESTAMPTZ
);
```

> **The invariant that matters:** `SUM(amount_cents) FILTER (WHERE direction = 'DEBIT') == SUM(amount_cents) FILTER (WHERE direction = 'CREDIT')` per transaction — this is what the reconciliation job checks continuously.

---

## Getting Started

### Prerequisites
- Java 21+, Docker Desktop, a Stripe test-mode account (free)

### 1 · Spin up the platform
```bash
git clone https://github.com/<your-username>/tally.git
cd tally
docker-compose up -d      # Kafka, Redis, Postgres, ClickHouse, Kafka UI, Grafana
```

### 2 · Run the services
```bash
cd ledger-service      && ./mvnw spring-boot:run
cd fraud-detector       && ./mvnw spring-boot:run
cd steadyflow           && ./mvnw spring-boot:run
cd alert-service        && ./mvnw spring-boot:run
```

### 3 · Configure Stripe
```bash
cp .env.example .env
# STRIPE_PUBLISHABLE_KEY=...
# STRIPE_SECRET_KEY=...
stripe listen --forward-to localhost:8080/webhooks/stripe
```

### 4 · Send a test transaction
```bash
curl -X POST http://localhost:8080/api/transactions \
  -H "Content-Type: application/json" \
  -d '{"accountId": 42, "amount": 15000, "currency": "usd", "cardToken": "tok_visa"}'
```

---

## Roadmap

**Near term**
- Native ClickHouse materialized views for the dashboard (skip the app-layer aggregation)
- CIDR-range IP filtering in SteadyFlow (currently exact-match only)
- Testcontainers-based integration tests across the Kafka → ledger write path

**Medium term**
- Saga/outbox pattern for the ledger-write ↔ Stripe-webhook consistency boundary (avoid dual-writes)
- Prometheus metrics with proper label cardinality (`algorithm`, `decision`, `backend`) across every service
- Composite rate-limit rules in SteadyFlow (e.g., per-second burst AND daily quota, evaluated together)

**Longer term**
- Adaptive rate limiting informed by the fraud pipeline's anomaly signal (a spike in fraud flags from an IP tightens its rate limit automatically) — the two systems talking to each other is the single biggest "wow" feature this platform can grow into
- Kubernetes manifests + Helm chart for a one-command cloud deploy
- Multi-currency ledger support with FX rate snapshots per transaction

---

## Why this project, in one paragraph

Most candidates show either a payments demo *or* a fraud-detection demo *or* a rate-limiter demo — three separate, shallow repos. Tally is the argument that these are the same problem: a system that has to make a correct, fast, defensible decision about money under adversarial conditions, at scale, without losing a single cent of the ledger along the way. That's the sentence to lead with when someone asks "walk me through this project."

---

<div align="center">

**Tally** · Java 21 · Spring Boot 3 · Kafka Streams · Redis · ClickHouse · Stripe

*Every transaction accounted for.*

</div>