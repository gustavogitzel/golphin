package eventbus

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// EventBus dispatches domain events to their handlers.
type EventBus interface {
	Dispatch(ctx context.Context, event golphin.Event) error
}

// eventBus delegates dispatching to an EventDispatcherRegistry.
type eventBus struct {
	dispatcherRegistry EventDispatcherRegistry
}

// NewEventBus builds an EventBus backed by the given dispatcher registry.
func NewEventBus(dispatcherRegistry EventDispatcherRegistry) EventBus {
	return &eventBus{dispatcherRegistry: dispatcherRegistry}
}

func (b *eventBus) Dispatch(ctx context.Context, event golphin.Event) error {
	return b.dispatcherRegistry.Dispatch(ctx, event)
}
