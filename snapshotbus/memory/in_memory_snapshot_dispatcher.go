// Package memory provides an in-process snapshot dispatcher.
package memory

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotbus"
)

// InMemorySnapshotDispatcher dispatches snapshots in-process by delegating to a
// SnapshotHandlerRegistry.
type InMemorySnapshotDispatcher[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	snapshotHandlerRegistry snapshotbus.SnapshotHandlerRegistry[ID, A]
}

// NewInMemorySnapshotDispatcher builds an in-memory snapshot dispatcher backed
// by the given handler registry.
func NewInMemorySnapshotDispatcher[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](snapshotHandlerRegistry snapshotbus.SnapshotHandlerRegistry[ID, A]) *InMemorySnapshotDispatcher[ID, A] {
	return &InMemorySnapshotDispatcher[ID, A]{snapshotHandlerRegistry: snapshotHandlerRegistry}
}

// Dispatch executes the snapshot through the handler registry.
func (d *InMemorySnapshotDispatcher[ID, A]) Dispatch(ctx context.Context, snapshot snapshotbus.DispatchedSnapshot[ID, A]) error {
	return d.snapshotHandlerRegistry.Handle(ctx, snapshot.Handled())
}

// Compile-time interface compliance.
var _ snapshotbus.SnapshotDispatcher[golphin.AggregateID, golphin.AggregateRoot[golphin.AggregateID]] = (*InMemorySnapshotDispatcher[golphin.AggregateID, golphin.AggregateRoot[golphin.AggregateID]])(nil)
