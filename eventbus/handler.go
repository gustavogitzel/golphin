package eventbus

import (
	"context"
	"fmt"

	"github.com/gustavogitzel/golphin"
)

// EventHandler processes a domain event. Implementations assert the concrete
// event type they expect.
type EventHandler interface {
	Handle(ctx context.Context, event golphin.Event) error
}

// Handler is a type-safe event handler for a concrete event type E.
type Handler[E golphin.Event] interface {
	Handle(ctx context.Context, event E) error
}

// EventHandlerFunc adapts a function to the EventHandler interface, allowing
// handlers to be registered as plain functions or closures.
type EventHandlerFunc func(ctx context.Context, event golphin.Event) error

func (f EventHandlerFunc) Handle(ctx context.Context, event golphin.Event) error {
	return f(ctx, event)
}

// AsHandler adapts a type-safe Handler[E] to a non-generic EventHandler,
// asserting the concrete event type. E may be a sealed-family interface (e.g.
// OrderEvent), in which case the assertion matches every concrete event that
// implements it.
func AsHandler[E golphin.Event](h Handler[E]) EventHandler {
	return EventHandlerFunc(func(ctx context.Context, event golphin.Event) error {
		e, ok := event.(E)
		if !ok {
			return fmt.Errorf("%w: got %T", ErrUnexpectedEvent, event)
		}
		return h.Handle(ctx, e)
	})
}
