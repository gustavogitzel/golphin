package eventbus

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// EventStreamBus dispatches event stream versions to their handlers.
type EventStreamBus[ID golphin.AggregateID, E golphin.Event] interface {
	Dispatch(ctx context.Context, eventStreamVersion golphin.EventStreamVersion[ID, E]) error
}

// eventStreamBus delegates dispatching to an EventStreamDispatcherRegistry.
type eventStreamBus[ID golphin.AggregateID, E golphin.Event] struct {
	dispatcherRegistry EventStreamDispatcherRegistry[ID, E]
}

// NewEventStreamBus builds an EventStreamBus backed by the given dispatcher
// registry.
func NewEventStreamBus[ID golphin.AggregateID, E golphin.Event](dispatcherRegistry EventStreamDispatcherRegistry[ID, E]) EventStreamBus[ID, E] {
	return &eventStreamBus[ID, E]{dispatcherRegistry: dispatcherRegistry}
}

func (b *eventStreamBus[ID, E]) Dispatch(ctx context.Context, eventStreamVersion golphin.EventStreamVersion[ID, E]) error {
	return b.dispatcherRegistry.Dispatch(ctx, eventStreamVersion)
}
