-- Author: kevingeorge
--
-- Phase 2: Idempotent consumers & Dead-Letter Queue (DLQ).
--
-- 1. processed_events: tracks which event_ids each consumer_group has already
--    handled, making at-least-once Kafka delivery safe under retries/rebalances.
-- 2. dlq_events: durable record of poison messages that exhausted exponential
--    backoff retries, supporting inspection and manual/automated replay.

CREATE TABLE IF NOT EXISTS processed_events (
    consumer_group TEXT NOT NULL,
    event_id       TEXT NOT NULL,
    event_type     TEXT NOT NULL DEFAULT '',
    aggregate_id   TEXT NOT NULL DEFAULT '',
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);

CREATE INDEX IF NOT EXISTS processed_events_at_idx ON processed_events (processed_at);

CREATE TABLE IF NOT EXISTS dlq_events (
    id             TEXT PRIMARY KEY,
    consumer_group TEXT NOT NULL,
    event_id       TEXT NOT NULL,
    topic          TEXT NOT NULL DEFAULT '',
    event_type     TEXT NOT NULL DEFAULT '',
    aggregate_id   TEXT NOT NULL DEFAULT '',
    payload        JSONB NOT NULL,
    error_message  TEXT NOT NULL,
    attempts       INT NOT NULL DEFAULT 1,
    status         TEXT NOT NULL DEFAULT 'pending', -- pending | replayed | discarded
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    replayed_at    TIMESTAMPTZ,
    CONSTRAINT dlq_status_valid CHECK (status IN ('pending', 'replayed', 'discarded')),
    CONSTRAINT dlq_group_event_unique UNIQUE (consumer_group, event_id)
);

CREATE INDEX IF NOT EXISTS dlq_events_pending_idx ON dlq_events (created_at) WHERE status = 'pending';
