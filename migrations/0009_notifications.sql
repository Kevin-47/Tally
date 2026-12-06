-- Author: kevingeorge
--
-- Phase 5: Notification Service.
--
-- Persists dispatched webhook / email / SMS notifications with UNIQUE (event_id)
-- so at-least-once Kafka deliveries never send duplicate customer notifications.

CREATE TABLE IF NOT EXISTS notifications (
    id         TEXT PRIMARY KEY,
    event_id   TEXT NOT NULL UNIQUE,
    order_id   TEXT NOT NULL DEFAULT '',
    event_type TEXT NOT NULL,
    channel    TEXT NOT NULL, -- webhook | email | sms
    recipient  TEXT NOT NULL,
    payload    JSONB NOT NULL,
    status     TEXT NOT NULL, -- sent | failed
    last_error TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS notifications_order_idx ON notifications (order_id, created_at);
