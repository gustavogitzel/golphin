package querybus

import (
	"context"
	"fmt"
)

// QueryHandler processes a query. Implementations assert the concrete query
// type they expect and return the query's result (any).
type QueryHandler interface {
	Handle(ctx context.Context, query Query) (any, error)
}

// Handler is a type-safe query handler for a concrete query type Q.
type Handler[Q Query] interface {
	Handle(ctx context.Context, query Q) (any, error)
}

// QueryHandlerFunc adapts a function to the QueryHandler interface, allowing
// handlers to be registered as plain functions or closures.
type QueryHandlerFunc func(ctx context.Context, query Query) (any, error)

func (f QueryHandlerFunc) Handle(ctx context.Context, query Query) (any, error) {
	return f(ctx, query)
}

// AsHandler adapts a type-safe Handler[Q] to a non-generic QueryHandler,
// asserting the concrete query type.
func AsHandler[Q Query](h Handler[Q]) QueryHandler {
	return QueryHandlerFunc(func(ctx context.Context, query Query) (any, error) {
		q, ok := query.(Q)
		if !ok {
			return nil, fmt.Errorf("%w: got %T", ErrUnexpectedQuery, query)
		}
		return h.Handle(ctx, q)
	})
}
