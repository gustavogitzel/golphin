-- Projection framework tables.
--
-- 1. projection_checkpoint: persists each projection subscription's cursor over
--    the global ordered event store, committed atomically with the read model.
-- 2. order_event_stream.created_tx: the xid8 stamp the projection manager's
--    snapshot-xmin filter needs to avoid the sequence-reservation gap (BUG 1),
--    mirroring the outbox tables.
--
-- Requires PostgreSQL >= 13 (xid8, pg_current_xact_id, pg_snapshot_xmin).

CREATE TABLE IF NOT EXISTS projection_checkpoint (
    subscription_name TEXT         PRIMARY KEY,
    last_global_id    BIGINT       NOT NULL,
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT now()
);

ALTER TABLE order_event_stream
    ADD COLUMN IF NOT EXISTS created_tx XID8 NOT NULL DEFAULT pg_current_xact_id();
