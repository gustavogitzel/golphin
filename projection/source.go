package projection

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// EventRecord is one raw row of the global ordered event store, as read by the
// projection manager. It carries the serialized payload and the aggregate key so
// the manager can deserialize it (via the event store) and route it to the right
// projection without carrying concrete event types — the same erasure the relay
// uses for its OutboxEntry.
type EventRecord struct {
	// GlobalID is the monotonic global id of the row (the checkpoint cursor).
	// Backend-specific: on Postgres it is the event stream table's BIGSERIAL id.
	GlobalID int64
	// AggregateKey identifies the aggregate ("type:id").
	AggregateKey golphin.AggregateKey
	// Version is the stream version.
	Version golphin.Version
	// Data is the serialized payload (the event store's raw bytes).
	Data []byte
	// SchemaID is the SchemaKey string needed to deserialize Data.
	SchemaID string
}

// Source reads the global ordered event store. It is the projection equivalent
// of the relay's outbox Store: backend-agnostic, non-generic, returning raw
// records the manager folds into read models.
//
// Contract of ReadAfter:
//
//  1. Reads up to limit records with GlobalID strictly greater than after, in
//     ascending GlobalID order.
//  2. Only returns rows whose creating transaction has committed before the read
//     snapshot (Postgres: created_tx < pg_snapshot_xmin(pg_current_snapshot())).
//     This is the same BUG 1 fix as the relay: it never skips a lower id that a
//     concurrent transaction reserved but has not committed yet.
type Source interface {
	ReadAfter(ctx context.Context, after int64, limit int) ([]EventRecord, error)
}

// HeadProvider reports the highest global id currently committed (the watermark
// a subscription must reach). It is optional — sources that implement it get the
// projection lag gauge; the rest simply omit it. Mirrors relay.StatsProvider.
type HeadProvider interface {
	Head(ctx context.Context) (int64, error)
}
