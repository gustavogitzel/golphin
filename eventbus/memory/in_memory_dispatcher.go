package memory

import (
	"context"

	"github.com/gustavogitzel/golphin/eventbus"
)

// InMemoryEventDispatcher dispatches events in-process by delegating to an
// EventHandlerRegistry.
// It is the concrete EventDispatcher for local execution. It wraps the
// DispatchedEvent into a HandledEvent (setting HandledOn) and delegates to the
// handler registry, which fans out to all handlers concurrently.
type InMemoryEventDispatcher struct {
	eventHandlerRegistry eventbus.EventHandlerRegistry
}

// NewInMemoryEventDispatcher builds an in-memory dispatcher backed by the given
// handler registry.
func NewInMemoryEventDispatcher(eventHandlerRegistry eventbus.EventHandlerRegistry) *InMemoryEventDispatcher {
	return &InMemoryEventDispatcher{eventHandlerRegistry: eventHandlerRegistry}
}

// Dispatch executes the event through the handler registry.
func (d *InMemoryEventDispatcher) Dispatch(ctx context.Context, event eventbus.DispatchedEvent) error {
	return d.eventHandlerRegistry.Handle(ctx, event.Handled())
}

// Compile-time interface compliance.
var _ eventbus.EventDispatcher = (*InMemoryEventDispatcher)(nil)
