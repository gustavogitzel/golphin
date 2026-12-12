package golphin

import "context"

// AggregateRepository loads aggregates, abstracting persistence.
type AggregateRepository[ID AggregateID, A AggregateRoot[ID]] interface {
	// Load loads the aggregate at its latest version. Returns (zero,
	// ErrAggregateNotFound) when it does not exist.
	Load(ctx context.Context, id ID) (AggregateInstance[ID, A], error)
	// LoadVersion loads the aggregate at a specific version. Returns (zero,
	// ErrAggregateNotFound) when it does not exist at that version.
	LoadVersion(ctx context.Context, id ID, version Version) (AggregateInstance[ID, A], error)
}
