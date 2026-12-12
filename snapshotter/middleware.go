package snapshotter

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// CheckSnapshotFunc computes the version range since the latest snapshot for an
// aggregate.
type CheckSnapshotFunc func(ctx context.Context, aggregateID golphin.AggregateID) (golphin.VersionRange, error)

// CheckSnapshotMiddleware wraps a check-snapshot execution (middleware). The
// first registered middleware is the outermost.
type CheckSnapshotMiddleware func(next CheckSnapshotFunc) CheckSnapshotFunc

// TakeSnapshotFunc takes a snapshot of an aggregate.
type TakeSnapshotFunc func(ctx context.Context, aggregateID golphin.AggregateID) error

// TakeSnapshotMiddleware wraps a take-snapshot execution (middleware). The
// first registered middleware is the outermost.
type TakeSnapshotMiddleware func(next TakeSnapshotFunc) TakeSnapshotFunc

// SnapshotterMiddleware observes snapshotter operations. Every field is optional
// (nil means no-op). Middlewares are type-erased: they observe the aggregate id
// (the aggregate type name is available via AggregateID.AggregateType()).
type SnapshotterMiddleware struct {
	CheckSnapshot CheckSnapshotMiddleware
	TakeSnapshot  TakeSnapshotMiddleware
}
