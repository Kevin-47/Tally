-- Author: kevingeorge
--
-- Phases 9 & 10: Fraud Review Queue, Refunds, Chargeback Disputes, and
-- Multi-Tenant scoping.

CREATE TABLE IF NOT EXISTS fraud_assessments (
    id              TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL DEFAULT '',
    operation       TEXT NOT NULL,
    from_account_id TEXT NOT NULL,
    to_account_id   TEXT NOT NULL DEFAULT '',
    amount          BIGINT NOT NULL,
    currency        TEXT NOT NULL DEFAULT 'USD',
    score           INT NOT NULL,
    decision        TEXT NOT NULL,
    signals         JSONB NOT NULL DEFAULT '[]'::jsonb,
    review_status   TEXT NOT NULL DEFAULT 'pending', -- pending | approved | rejected
    analyst_note    TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    reviewed_at     TIMESTAMPTZ,
    CONSTRAINT fraud_review_status_valid CHECK (review_status IN ('pending', 'approved', 'rejected'))
);

CREATE INDEX IF NOT EXISTS fraud_assessments_pending_idx
    ON fraud_assessments (created_at DESC)
    WHERE review_status = 'pending';

CREATE TABLE IF NOT EXISTS refunds (
    id              TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    order_id        TEXT NOT NULL DEFAULT '',
    transfer_id     TEXT NOT NULL,
    amount          BIGINT NOT NULL CHECK (amount > 0),
    currency        TEXT NOT NULL,
    reason          TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL DEFAULT 'posted',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS disputes (
    id              TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    order_id        TEXT NOT NULL DEFAULT '',
    merchant_id     TEXT NOT NULL,
    customer_id     TEXT NOT NULL,
    amount          BIGINT NOT NULL CHECK (amount > 0),
    currency        TEXT NOT NULL,
    hold_id         TEXT NOT NULL DEFAULT '',
    transfer_id     TEXT NOT NULL DEFAULT '',
    reason          TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL DEFAULT 'open', -- open | won | lost
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at     TIMESTAMPTZ,
    CONSTRAINT dispute_status_valid CHECK (status IN ('open', 'won', 'lost'))
);

ALTER TABLE accounts ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';
ALTER TABLE orders   ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';
