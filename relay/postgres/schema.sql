-- Event relay outbox (PostgreSQL). Written by the relay outbox middleware in the
-- SAME transaction as the event-store append; read by the relay worker with a
-- snapshot-xmin filter to avoid the sequence-reservation gap (BUG 1).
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

-- Read path: ORDER BY id LIMIT N with a dynamic xmin filter. The xmin filter is
-- dynamic, so it cannot be a partial index; this plain index covers the ORDER BY.
CREATE INDEX IF NOT EXISTS event_outbox_id_idx ON event_outbox (id);
