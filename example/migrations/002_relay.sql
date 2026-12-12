-- Relay outbox tables (event-relay + snapshot-relay deployments).
--
-- The writer (worker) appends to these tables in the SAME transaction as the
-- event-store append / snapshot-store save (via the relay outbox middleware).
-- The relay deployments read them with a snapshot-xmin filter (FOR UPDATE SKIP
-- LOCKED) and publish to Kafka, then DELETE the processed rows.
--
-- Requires PostgreSQL >= 13 (xid8, pg_current_xact_id, pg_snapshot_xmin).

CREATE TABLE IF NOT EXISTS event_outbox (
    id             BIGSERIAL     PRIMARY KEY,
    aggregate_type TEXT          NOT NULL,
    aggregate_id   TEXT          NOT NULL,
    version        BIGINT        NOT NULL,
    data           BYTEA         NOT NULL,
    schema_id      TEXT          NOT NULL,
    created_tx     XID8          NOT NULL DEFAULT pg_current_xact_id(),
    created_at     TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS event_outbox_id_idx ON event_outbox (id);

CREATE TABLE IF NOT EXISTS snapshot_outbox (
    id             BIGSERIAL     PRIMARY KEY,
    aggregate_type TEXT          NOT NULL,
    aggregate_id   TEXT          NOT NULL,
    version        BIGINT        NOT NULL,
    data           BYTEA         NOT NULL,
    schema_id      TEXT          NOT NULL,
    created_tx     XID8          NOT NULL DEFAULT pg_current_xact_id(),
    created_at     TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS snapshot_outbox_id_idx ON snapshot_outbox (id);
