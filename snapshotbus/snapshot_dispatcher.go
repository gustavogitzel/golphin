package snapshotbus

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// SnapshotDispatcher dispatches a DispatchedSnapshot.
type SnapshotDispatcher[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] interface {
	Dispatch(ctx context.Context, snapshot DispatchedSnapshot[ID, A]) error
}
