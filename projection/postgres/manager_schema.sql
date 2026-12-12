-- Manager integration test schema: a dedicated event stream table (with the
-- created_tx XID8 column the projection source's snapshot-xmin filter needs) and
-- a checkpoint table. Uses distinct names so it never clashes with the example
-- migrations or the other projection integration test.
--
-- Requires PostgreSQL >= 13 (xid8, pg_current_xact_id, pg_snapshot_xmin).

CREATE TABLE IF NOT EXISTS projection_test_event_stream (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stream_id text NOT NULL,
    version integer NOT NULL,
    data bytea NOT NULL,
    "schema" text NOT NULL,
    first_event_occurred_on timestamptz NOT NULL,
    last_event_occurred_on timestamptz NOT NULL,
    total_events integer NOT NULL,
    created_tx XID8 NOT NULL DEFAULT pg_current_xact_id(),
    CONSTRAINT projection_test_event_stream_unique UNIQUE (stream_id, version)
);

CREATE TABLE IF NOT EXISTS projection_test_checkpoint (
    subscription_name TEXT         PRIMARY KEY,
    last_global_id    BIGINT       NOT NULL,
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT now()
);
