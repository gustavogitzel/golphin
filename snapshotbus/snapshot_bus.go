// Package snapshotbus dispatches aggregate snapshots to their handlers.
package snapshotbus

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// SnapshotBus dispatches aggregate snapshots to their handlers.
type SnapshotBus[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] interface {
	Dispatch(ctx context.Context, snapshot golphin.AggregateSnapshot[ID, A]) error
}

// snapshotBus delegates dispatching to a SnapshotDispatcherRegistry.
type snapshotBus[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	dispatcherRegistry SnapshotDispatcherRegistry[ID, A]
}

// NewSnapshotBus builds a SnapshotBus backed by the given dispatcher registry.
func NewSnapshotBus[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](dispatcherRegistry SnapshotDispatcherRegistry[ID, A]) SnapshotBus[ID, A] {
	return &snapshotBus[ID, A]{dispatcherRegistry: dispatcherRegistry}
}

// Dispatch delegates the snapshot to the dispatcher registry.
func (b *snapshotBus[ID, A]) Dispatch(ctx context.Context, snapshot golphin.AggregateSnapshot[ID, A]) error {
	return b.dispatcherRegistry.Dispatch(ctx, snapshot)
}
