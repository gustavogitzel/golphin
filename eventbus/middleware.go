package eventbus

import "context"

// DispatchFunc executes a dispatcher.
type DispatchFunc func(ctx context.Context, event DispatchedEvent) error

// DispatchMiddleware wraps dispatcher execution (middleware). The first
// registered middleware is the outermost.
type DispatchMiddleware func(next DispatchFunc) DispatchFunc

// HandleFunc executes a handler.
type HandleFunc func(ctx context.Context, event HandledEvent) error

// HandlerMiddleware wraps handler execution (middleware). The first registered
// middleware is the outermost.
type HandlerMiddleware func(next HandleFunc) HandleFunc
