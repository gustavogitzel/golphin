package eventstore

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// AppendFunc is the type-erased append execution. It receives the observable
// context (store id, aggregate id) and the already-serialized raw stream
// version to persist.
type AppendFunc func(ctx context.Context, id EventStoreID, aggregateID golphin.AggregateID, raw RawEventStreamVersion) error

// AppendMiddleware wraps an append execution.
type AppendMiddleware func(next AppendFunc) AppendFunc

// LoadFunc is the type-erased load execution, returning the raw stream versions.
type LoadFunc func(ctx context.Context, id EventStoreID, aggregateID golphin.AggregateID) ([]RawEventStreamVersion, error)

// LoadMiddleware wraps a load execution.
type LoadMiddleware func(next LoadFunc) LoadFunc

// FindLatestFunc is the type-erased find-latest-version execution.
type FindLatestFunc func(ctx context.Context, id EventStoreID, aggregateID golphin.AggregateID) (golphin.Version, error)

// FindLatestMiddleware wraps a find-latest-version execution.
type FindLatestMiddleware func(next FindLatestFunc) FindLatestFunc

// EventStoreMiddleware observes each event store operation. Every field is
// optional (nil means no-op). Middlewares are type-erased: they observe the
// store id and aggregate id (the aggregate type name is available via
// AggregateID.AggregateType()); the generic event type E is not visible to them.
type EventStoreMiddleware struct {
	AppendToStream              AppendMiddleware
	LoadEventStream             LoadMiddleware
	LoadEventStreamAfterVersion LoadMiddleware
	LoadEventStreamUpToVersion  LoadMiddleware
	LoadEventStreamRange        LoadMiddleware
	FindLatestVersion           FindLatestMiddleware
}
