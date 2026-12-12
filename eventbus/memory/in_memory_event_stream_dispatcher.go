package memory

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
)

// InMemoryEventStreamDispatcher dispatches event stream versions in-process by
// delegating to an EventStreamHandlerRegistry.
type InMemoryEventStreamDispatcher[ID golphin.AggregateID, E golphin.Event] struct {
	eventStreamHandlerRegistry eventbus.EventStreamHandlerRegistry[ID, E]
}

// NewInMemoryEventStreamDispatcher builds an in-memory stream dispatcher backed
// by the given handler registry.
func NewInMemoryEventStreamDispatcher[ID golphin.AggregateID, E golphin.Event](eventStreamHandlerRegistry eventbus.EventStreamHandlerRegistry[ID, E]) *InMemoryEventStreamDispatcher[ID, E] {
	return &InMemoryEventStreamDispatcher[ID, E]{eventStreamHandlerRegistry: eventStreamHandlerRegistry}
}

// Dispatch executes the event stream version through the handler registry.
func (d *InMemoryEventStreamDispatcher[ID, E]) Dispatch(ctx context.Context, eventStreamVersion eventbus.DispatchedEventStreamVersion[ID, E]) error {
	return d.eventStreamHandlerRegistry.Handle(ctx, eventStreamVersion.Handled())
}

// Compile-time interface compliance.
var _ eventbus.EventStreamDispatcher[golphin.AggregateID, golphin.Event] = (*InMemoryEventStreamDispatcher[golphin.AggregateID, golphin.Event])(nil)
