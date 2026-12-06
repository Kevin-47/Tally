-- Author: kevingeorge
--
-- ClickHouse analytics schema for payments-platform-core.

CREATE TABLE IF NOT EXISTS scored_transactions (
    event_time      DateTime64(3, 'UTC'),
    trace_id        String,
    operation       LowCardinality(String),
    from_account_id String,
    to_account_id   String,
    amount          Int64,
    currency        LowCardinality(String),
    fraud_score     UInt8,
    decision        LowCardinality(String)
) ENGINE = MergeTree()
ORDER BY (event_time, decision, from_account_id);
