-- Author: kevingeorge
--
-- Phase 3: Inventory Service with TTL reservations.
--
-- Guarantees enforced at the database level:
--   1. No overselling: CHECK (reserved >= 0 AND reserved <= total) + row-level
--      SELECT ... FOR UPDATE on inventory_items.
--   2. Idempotent reservations: UNIQUE (idempotency_key) on inventory_reservations.
--   3. Automatic TTL expiry: partial index on expires_at WHERE status = 'reserved'
--      for cheap FOR UPDATE SKIP LOCKED expiry sweeps.

CREATE TABLE IF NOT EXISTS inventory_items (
    sku        TEXT PRIMARY KEY,
    name       TEXT NOT NULL DEFAULT '',
    total      BIGINT NOT NULL DEFAULT 0,
    reserved   BIGINT NOT NULL DEFAULT 0,
    version    BIGINT NOT NULL DEFAULT 1,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT inventory_total_non_negative CHECK (total >= 0),
    CONSTRAINT inventory_reserved_within_total CHECK (reserved >= 0 AND reserved <= total)
);

CREATE TABLE IF NOT EXISTS inventory_reservations (
    id              TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    order_id        TEXT NOT NULL DEFAULT '',
    sku             TEXT NOT NULL REFERENCES inventory_items(sku),
    quantity        BIGINT NOT NULL,
    status          TEXT NOT NULL, -- reserved | committed | released | expired
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at      TIMESTAMPTZ,
    CONSTRAINT reservation_qty_positive CHECK (quantity > 0),
    CONSTRAINT reservation_status_valid CHECK (status IN ('reserved', 'committed', 'released', 'expired'))
);

CREATE INDEX IF NOT EXISTS inventory_reservations_active_expiry_idx
    ON inventory_reservations (expires_at)
    WHERE status = 'reserved';
