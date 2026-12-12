package querybus

import "context"

// DispatchFunc executes a dispatcher and returns its result.
type DispatchFunc func(ctx context.Context, query DispatchedQuery) (any, error)

// DispatchMiddleware wraps dispatcher execution (middleware). The first
// registered middleware is the outermost.
type DispatchMiddleware func(next DispatchFunc) DispatchFunc

// HandleFunc executes a handler and returns its result.
type HandleFunc func(ctx context.Context, query HandledQuery) (any, error)

// HandlerMiddleware wraps handler execution (middleware). The first registered
// middleware is the outermost.
type HandlerMiddleware func(next HandleFunc) HandleFunc
