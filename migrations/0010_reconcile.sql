-- Author: kevingeorge
--
-- Phase 6: Scheduled Ledger Reconciliation audit log.
--
-- Records periodic checks verifying:
--   1. Every transfer's entries sum to zero.
--   2. Every account's settled balance equals the sum of its entries.
--   3. Every CONFIRMED order has a posted capture transfer, and no cancelled/rejected
--      order has a posted capture.

CREATE TABLE IF NOT EXISTS reconciliation_runs (
    id                TEXT PRIMARY KEY,
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    accounts_checked  INT NOT NULL DEFAULT 0,
    transfers_checked INT NOT NULL DEFAULT 0,
    orders_checked    INT NOT NULL DEFAULT 0,
    mismatches_found  INT NOT NULL DEFAULT 0,
    status            TEXT NOT NULL, -- clean | mismatch
    details           JSONB NOT NULL DEFAULT '[]'::jsonb
);

CREATE INDEX IF NOT EXISTS reconciliation_runs_at_idx ON reconciliation_runs (started_at DESC);
