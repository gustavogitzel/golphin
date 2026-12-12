package snapshotbus

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// SnapshotHandler handles an AggregateSnapshot.
type SnapshotHandler[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] interface {
	Handle(ctx context.Context, snapshot golphin.AggregateSnapshot[ID, A]) error
}
