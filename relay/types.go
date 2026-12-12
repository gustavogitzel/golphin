// Package relay is the outbox relay: a worker loop that reads serialized stream
// versions from an outbox and pushes them to a sink (Kafka, event bus, read
// model, ...) with at-least-once semantics.
//
// The relay is non-generic: it carries golphin.AggregateKey and serialized bytes
// (OutboxEntry), never concrete event types. Deserialization is the handler's
// responsibility when it needs the concrete payload.
package relay

import (
	"time"

	"github.com/gustavogitzel/golphin"
)

// OutboxEntry is one row of the outbox: a serialized stream version with a
// monotonic id for checkpointing and the transaction/lease metadata the backend
// needs to coordinate workers.
type OutboxEntry struct {
	// ID is the monotonic outbox id (checkpoint cursor). Backend-specific type,
	// exposed as int64 for a uniform contract.
	ID int64
	// AggregateKey identifies the aggregate ("type:id").
	AggregateKey golphin.AggregateKey
	// Version is the stream version.
	Version golphin.Version
	// Data is the serialized payload (the event-store's raw bytes).
	Data []byte
	// SchemaID is the SchemaKey string needed to deserialize Data.
	SchemaID string
	// CreatedAt is when the outbox entry was written.
	CreatedAt time.Time
}
