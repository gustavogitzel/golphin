-- Snapshot relay outbox (PostgreSQL). Written by the snapshot outbox middleware
-- in the SAME transaction as the snapshot-store save; read by the relay worker
-- with a snapshot-xmin filter to avoid the sequence-reservation gap (the same
-- BUG 1 fix as the event outbox).
--
-- Same shape as event_outbox: the shared relay/postgres.Store reads
-- (aggregate_type, aggregate_id, version, data, schema_id, created_at) from any
-- table, so the snapshot relay reuses it verbatim.
--
-- Requires PostgreSQL >= 13 (xid8, pg_current_xact_id, pg_snapshot_xmin).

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
