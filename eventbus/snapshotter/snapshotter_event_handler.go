package snapshotter

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
)

// SnapshotterEventHandler triggers a snapshot for the event's aggregate. It
// implements eventbus.EventHandler, so it can be registered for any event type.
type SnapshotterEventHandler struct {
	snapshotter Snapshotter
}

// NewSnapshotterEventHandler builds a SnapshotterEventHandler.
func NewSnapshotterEventHandler(snapshotter Snapshotter) *SnapshotterEventHandler {
	return &SnapshotterEventHandler{snapshotter: snapshotter}
}

// Handle snapshots the event's aggregate if the threshold has been reached.
func (h *SnapshotterEventHandler) Handle(ctx context.Context, event golphin.Event) error {
	return h.snapshotter.TakeSnapshotIfNeeded(ctx, event.AggregateID())
}

// Compile-time interface compliance.
var _ eventbus.EventHandler = (*SnapshotterEventHandler)(nil)
