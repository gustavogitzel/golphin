package snapshotter

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
)

// SnapshotterEventStreamHandler triggers a snapshot for the event stream's
// aggregate. It implements eventbus.EventStreamHandler.
type SnapshotterEventStreamHandler[ID golphin.AggregateID, E golphin.Event] struct {
	snapshotter Snapshotter
}

// NewSnapshotterEventStreamHandler builds a SnapshotterEventStreamHandler.
func NewSnapshotterEventStreamHandler[ID golphin.AggregateID, E golphin.Event](snapshotter Snapshotter) *SnapshotterEventStreamHandler[ID, E] {
	return &SnapshotterEventStreamHandler[ID, E]{snapshotter: snapshotter}
}

// Handle snapshots the event stream version's aggregate if the threshold has
// been reached.
func (h *SnapshotterEventStreamHandler[ID, E]) Handle(ctx context.Context, eventStreamVersion golphin.EventStreamVersion[ID, E]) error {
	return h.snapshotter.TakeSnapshotIfNeeded(ctx, eventStreamVersion.AggregateID)
}

// Compile-time interface compliance.
var _ eventbus.EventStreamHandler[golphin.AggregateID, golphin.Event] = (*SnapshotterEventStreamHandler[golphin.AggregateID, golphin.Event])(nil)
