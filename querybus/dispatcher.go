package querybus

import "context"

// QueryDispatcher dispatches a DispatchedQuery. Implementations decide how to
// execute the query (in-memory, ...).
type QueryDispatcher interface {
	Dispatch(ctx context.Context, query DispatchedQuery) error
	DispatchAndReturn(ctx context.Context, query DispatchedQuery) (any, error)
}
