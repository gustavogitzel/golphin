package snapshotstore

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// SaveFunc is the type-erased save execution. It receives the observable
// context (store id, aggregate id) and the already-serialized raw snapshot.
type SaveFunc func(ctx context.Context, id SnapshotStoreID, aggregateID golphin.AggregateID, raw RawAggregateSnapshot) error

// SaveMiddleware wraps a save execution.
type SaveMiddleware func(next SaveFunc) SaveFunc

// FindFunc is the type-erased find execution, returning the raw snapshot (nil
// when absent).
type FindFunc func(ctx context.Context, id SnapshotStoreID, aggregateID golphin.AggregateID) (*RawAggregateSnapshot, error)

// FindMiddleware wraps a find execution.
type FindMiddleware func(next FindFunc) FindFunc

// RemoveFunc is the type-erased remove execution. version is nil when removing
// all snapshots of an aggregate, non-nil when removing a single version.
type RemoveFunc func(ctx context.Context, id SnapshotStoreID, aggregateID golphin.AggregateID, version *golphin.Version) error

// RemoveMiddleware wraps a remove execution.
type RemoveMiddleware func(next RemoveFunc) RemoveFunc

// FindLatestFunc is the type-erased find-latest-version execution.
type FindLatestFunc func(ctx context.Context, id SnapshotStoreID, aggregateID golphin.AggregateID) (golphin.Version, error)

// FindLatestMiddleware wraps a find-latest-version execution.
type FindLatestMiddleware func(next FindLatestFunc) FindLatestFunc

// SnapshotStoreMiddleware observes each snapshot store operation. Every field is
// optional (nil means no-op). Middlewares are type-erased: they observe the store
// id and aggregate id (the aggregate type name is available via
// AggregateID.AggregateType()); the generic root type A is not visible to them.
// The four find variants (snapshot, latest, latest-after-version,
// latest-up-to-version) share the same FindMiddleware: the version/range is
// captured by the store, not passed to the decorator.
type SnapshotStoreMiddleware struct {
	SaveSnapshot      SaveMiddleware
	FindSnapshot      FindMiddleware
	RemoveSnapshot    RemoveMiddleware
	FindLatestVersion FindLatestMiddleware
}
