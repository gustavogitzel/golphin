-- Event stream table.
CREATE TABLE IF NOT EXISTS order_event_stream (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stream_id text NOT NULL,
    version integer NOT NULL,
    data bytea NOT NULL,
    "schema" text NOT NULL,
    first_event_occurred_on timestamptz NOT NULL,
    last_event_occurred_on timestamptz NOT NULL,
    total_events integer NOT NULL,
    CONSTRAINT order_event_stream_stream_version_unique UNIQUE (stream_id, version)
);

-- Snapshot table (all-versions mode).
CREATE TABLE IF NOT EXISTS order_snapshot (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    snapshot_id text NOT NULL,
    version integer NOT NULL,
    data bytea NOT NULL,
    "schema" text NOT NULL,
    taken_on timestamptz NOT NULL,
    CONSTRAINT order_snapshot_snapshot_version_unique UNIQUE (snapshot_id, version)
);

-- Schema table.
CREATE TABLE IF NOT EXISTS order_schema (
    schema_id text NOT NULL,
    schema_version text NOT NULL,
    schema_definition text NOT NULL,
    PRIMARY KEY (schema_id, schema_version)
);
