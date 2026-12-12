package memory

import (
	"context"

	"github.com/gustavogitzel/golphin/querybus"
)

// InMemoryQueryDispatcher executes queries in-process by delegating to a
// QueryHandlerRegistry.
// It is the concrete QueryDispatcher for local execution. It wraps the
// DispatchedQuery into a HandledQuery (setting HandledOn) and delegates to the
// handler registry.
type InMemoryQueryDispatcher struct {
	queryHandlerRegistry querybus.QueryHandlerRegistry
}

// NewInMemoryQueryDispatcher builds an in-memory dispatcher backed by the given
// handler registry.
func NewInMemoryQueryDispatcher(queryHandlerRegistry querybus.QueryHandlerRegistry) *InMemoryQueryDispatcher {
	return &InMemoryQueryDispatcher{queryHandlerRegistry: queryHandlerRegistry}
}

// Dispatch executes the query and discards its result.
func (d *InMemoryQueryDispatcher) Dispatch(ctx context.Context, query querybus.DispatchedQuery) error {
	_, err := d.DispatchAndReturn(ctx, query)
	return err
}

// DispatchAndReturn executes the query and returns its result.
func (d *InMemoryQueryDispatcher) DispatchAndReturn(ctx context.Context, query querybus.DispatchedQuery) (any, error) {
	return d.queryHandlerRegistry.Handle(ctx, query.Handled())
}

// Compile-time interface compliance.
var _ querybus.QueryDispatcher = (*InMemoryQueryDispatcher)(nil)
