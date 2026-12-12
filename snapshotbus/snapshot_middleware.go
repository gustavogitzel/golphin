package snapshotbus

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// SnapshotDispatchFunc executes a snapshot dispatcher.
type SnapshotDispatchFunc[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] func(ctx context.Context, snapshot DispatchedSnapshot[ID, A]) error

// SnapshotDispatcherMiddleware wraps snapshot dispatcher execution (middleware).
// The first registered middleware is the outermost.
type SnapshotDispatcherMiddleware[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] func(next SnapshotDispatchFunc[ID, A]) SnapshotDispatchFunc[ID, A]

// SnapshotHandleFunc executes a snapshot handler.
type SnapshotHandleFunc[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] func(ctx context.Context, snapshot HandledSnapshot[ID, A]) error

// SnapshotHandlerMiddleware wraps snapshot handler execution (middleware). The
// first registered middleware is the outermost.
type SnapshotHandlerMiddleware[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] func(next SnapshotHandleFunc[ID, A]) SnapshotHandleFunc[ID, A]
