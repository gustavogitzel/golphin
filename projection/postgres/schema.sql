-- Projection checkpoint store (PostgreSQL). Written by the projection manager in
-- the SAME transaction as the read-model write, so a subscription's progress and
-- its read model are atomic. Read by the manager at start-up and after each
-- applied batch.

CREATE TABLE IF NOT EXISTS projection_checkpoint (
    subscription_name TEXT         PRIMARY KEY,
    last_global_id    BIGINT       NOT NULL,
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT now()
);
