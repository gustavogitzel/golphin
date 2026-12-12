-- Order summary read model: the `order-summary` projection folds the global
-- ordered event store into this table, one row per aggregate, queryable by
-- customer. The last_version column backs the idempotency guard (only apply a
-- version when it is strictly newer than the stored one), so at-least-once
-- delivery and replay-from-zero never double-apply.

CREATE TABLE IF NOT EXISTS order_summary (
    aggregate_id TEXT PRIMARY KEY,
    customer_id  TEXT NOT NULL,
    amount       INTEGER NOT NULL,
    status       TEXT NOT NULL,
    last_version BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS order_summary_customer_id_idx ON order_summary (customer_id);
