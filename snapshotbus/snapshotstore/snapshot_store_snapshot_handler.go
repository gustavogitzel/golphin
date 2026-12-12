// Package snapshotstore bridges the snapshot bus with the snapshot store: a
// snapshot is saved to the snapshot store, swallowing concurrency errors so the
// save is idempotent.
package snapshotstore

import (
	"context"
	"errors"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotbus"
	sstore "github.com/gustavogitzel/golphin/snapshotstore"
)

// SnapshotStoreSnapshotHandler saves a snapshot to the snapshot store. It
// implements snapshotbus.SnapshotHandler.
type SnapshotStoreSnapshotHandler[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	snapshotStoreRegistry *sstore.SnapshotStoreRegistry
}

// NewSnapshotStoreSnapshotHandler builds a SnapshotStoreSnapshotHandler.
func NewSnapshotStoreSnapshotHandler[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](snapshotStoreRegistry *sstore.SnapshotStoreRegistry) *SnapshotStoreSnapshotHandler[ID, A] {
	return &SnapshotStoreSnapshotHandler[ID, A]{snapshotStoreRegistry: snapshotStoreRegistry}
}

// Handle saves the snapshot, swallowing concurrency errors (the snapshot has
// already been stored).
func (h *SnapshotStoreSnapshotHandler[ID, A]) Handle(ctx context.Context, snapshot golphin.AggregateSnapshot[ID, A]) error {
	err := sstore.RegistrySaveSnapshot[ID, A](ctx, h.snapshotStoreRegistry, snapshot)
	var ce sstore.SnapshotStoreConcurrencyError
	if errors.As(err, &ce) {
		// it's ok, the snapshot has already been stored
		return nil
	}
	return err
}

// Compile-time interface compliance.
var _ snapshotbus.SnapshotHandler[golphin.AggregateID, golphin.AggregateRoot[golphin.AggregateID]] = (*SnapshotStoreSnapshotHandler[golphin.AggregateID, golphin.AggregateRoot[golphin.AggregateID]])(nil)
