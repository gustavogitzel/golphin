// Package querybus is the CQRS read side: it dispatches queries to type-safe
// handlers through a registry, with middleware extension points.
package querybus

import "context"

// QueryBus dispatches queries to their handlers.
type QueryBus interface {
	Dispatch(ctx context.Context, query Query) error
	DispatchAndReturn(ctx context.Context, query Query) (any, error)
}

// queryBus delegates dispatching to a QueryDispatcherRegistry.
type queryBus struct {
	dispatcherRegistry QueryDispatcherRegistry
}

// NewQueryBus builds a QueryBus backed by the given dispatcher registry.
func NewQueryBus(dispatcherRegistry QueryDispatcherRegistry) QueryBus {
	return &queryBus{dispatcherRegistry: dispatcherRegistry}
}

func (b *queryBus) Dispatch(ctx context.Context, query Query) error {
	return b.dispatcherRegistry.Dispatch(ctx, query)
}

func (b *queryBus) DispatchAndReturn(ctx context.Context, query Query) (any, error) {
	return b.dispatcherRegistry.DispatchAndReturn(ctx, query)
}
