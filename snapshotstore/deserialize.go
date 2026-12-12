package snapshotstore

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// DeserializeSnapshot deserializes a raw snapshot back into the aggregate root.
// It is the public counterpart of the internal deserializeRoot used by Find*,
// exposed so the relay can re-hydrate snapshot outbox entries before dispatching
// them to the snapshot bus.
func DeserializeSnapshot[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ctx context.Context, s *SnapshotStore, raw RawAggregateSnapshot) (A, error) {
	return deserializeRoot[ID, A](ctx, s, &raw)
}
