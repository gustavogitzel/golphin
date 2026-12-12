// Package projection is the read-model projection framework: a subscription
// consumes the global ordered event store and folds each stream version into a
// read model (relational table, in-memory view, search index, ...), checkpointing
// its progress so it can catch up, restart, or replay from zero.
//
// It mirrors Axon's TrackingEventProcessor and Marten's IProjection: the source
// is the event store (not a message bus), so catch-up and live are the same loop
// at different distances from the head, and replay is just resetting the
// checkpoint.
package projection

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// Projection folds event stream versions into a read model. It is the user's
// code: the sink (relational table, in-memory view, search index, ...) is the
// projection's responsibility, not a separate generic store.
//
// Apply must be idempotent — the projection may receive the same stream version
// more than once under at-least-once delivery (crash between applying and
// committing the checkpoint, or replay from zero). The recommended pattern is an
// upsert with a version guard (last_version < incoming version).
type Projection[ID golphin.AggregateID, E golphin.Event] interface {
	Apply(ctx context.Context, esv golphin.EventStreamVersion[ID, E]) error
}
