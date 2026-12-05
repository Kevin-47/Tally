-- Author: kevingeorge
--
-- Phase 4: Order Service & Persisted Saga State Machine.
--
-- Persists the full checkout saga state:
--   PENDING -> RESERVED -> AUTHORIZED -> CONFIRMED
--   or compensations: COMPENSATING -> CANCELLED | REJECTED | PAYMENT_FAILED
-- so in-flight orders survive crashes and resume cleanly on restart.

CREATE TABLE IF NOT EXISTS orders (
    id                  TEXT PRIMARY KEY,
    idempotency_key     TEXT NOT NULL UNIQUE,
    customer_account_id TEXT NOT NULL,
    merchant_account_id TEXT NOT NULL,
    sku                 TEXT NOT NULL,
    quantity            BIGINT NOT NULL,
    amount              BIGINT NOT NULL,
    currency            TEXT NOT NULL,
    status              TEXT NOT NULL,
    reservation_id      TEXT NOT NULL DEFAULT '',
    hold_id             TEXT NOT NULL DEFAULT '',
    capture_transfer_id TEXT NOT NULL DEFAULT '',
    failure_reason      TEXT NOT NULL DEFAULT '',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT order_qty_positive CHECK (quantity > 0),
    CONSTRAINT order_amt_positive CHECK (amount > 0),
    CONSTRAINT order_status_valid CHECK (
        status IN (
            'PENDING', 'RESERVED', 'AUTHORIZED', 'CONFIRMED',
            'COMPENSATING', 'CANCELLED', 'REJECTED', 'PAYMENT_FAILED'
        )
    )
);

CREATE INDEX IF NOT EXISTS orders_inflight_idx
    ON orders (updated_at)
    WHERE status IN ('PENDING', 'RESERVED', 'AUTHORIZED', 'COMPENSATING');

CREATE TABLE IF NOT EXISTS saga_steps (
    id         TEXT PRIMARY KEY,
    order_id   TEXT NOT NULL REFERENCES orders(id),
    step       TEXT NOT NULL,
    status     TEXT NOT NULL,
    detail     TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS saga_steps_order_idx ON saga_steps (order_id, created_at);
