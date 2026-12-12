package commandbus

import "context"

// DispatchFunc executes a dispatcher and returns its result.
type DispatchFunc func(ctx context.Context, command DispatchedCommand) (any, error)

// DispatchMiddleware wraps dispatcher execution (middleware). The first
// registered middleware is the outermost.
type DispatchMiddleware func(next DispatchFunc) DispatchFunc

// HandleFunc executes a handler and returns its result.
type HandleFunc func(ctx context.Context, command HandledCommand) (any, error)

// HandlerMiddleware wraps handler execution (middleware). The first registered
// middleware is the outermost.
type HandlerMiddleware func(next HandleFunc) HandleFunc

// CommandHandlerMiddleware wraps a resolved command handler (e.g. to serialize
// its execution with a distributed mutex). Middlewares are applied by the
// handler registry after resolving the handler for a command, before the
// handler middlewares. It operates on the non-generic CommandHandler (the
// concrete command type is asserted by the handler itself).
type CommandHandlerMiddleware func(next CommandHandler) CommandHandler
