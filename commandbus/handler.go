package commandbus

import (
	"context"
	"fmt"
)

// CommandHandler processes a command. Implementations assert the concrete
// command type they expect and return the command's result (any).
type CommandHandler interface {
	Handle(ctx context.Context, command Command) (any, error)
}

// Handler is a type-safe command handler for a concrete command type C.
type Handler[C Command] interface {
	Handle(ctx context.Context, command C) (any, error)
}

// CommandHandlerFunc adapts a function to the CommandHandler interface,
// allowing handlers to be registered as plain functions or closures.
type CommandHandlerFunc func(ctx context.Context, command Command) (any, error)

func (f CommandHandlerFunc) Handle(ctx context.Context, command Command) (any, error) {
	return f(ctx, command)
}

// AsHandler adapts a type-safe Handler[C] to a non-generic CommandHandler,
// asserting the concrete command type. If h also implements
// MutexCommandHandler, the mutex configuration is preserved through the
// non-generic boundary (see commandbus/mutex.NewMutexCommandHandlerMiddleware).
func AsHandler[C Command](h Handler[C]) CommandHandler {
	base := CommandHandlerFunc(func(ctx context.Context, command Command) (any, error) {
		c, ok := command.(C)
		if !ok {
			return nil, fmt.Errorf("%w: got %T", ErrUnexpectedCommand, command)
		}
		return h.Handle(ctx, c)
	})
	if mh, ok := any(h).(MutexCommandHandler); ok {
		return mutexAwareHandler{CommandHandler: base, config: mh.MutexConfig()}
	}
	return base
}
