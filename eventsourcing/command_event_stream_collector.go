package eventsourcing

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// CommandEventStreamCollector persists and dispatches a collected event stream
// version. Append persists to the event store, DispatchStream and DispatchEvents
// publish to the event stream bus and the event bus respectively. The
// EventSourcedCommandHandler drives them according to the dispatcher behavior
// and dispatch targets.
type CommandEventStreamCollector[ID golphin.AggregateID, E golphin.Event] struct {
	// Append persists the event stream version to the event store.
	Append func(ctx context.Context, esv golphin.EventStreamVersion[ID, E]) error
	// DispatchStream dispatches the event stream version to the event stream bus.
	DispatchStream func(ctx context.Context, esv golphin.EventStreamVersion[ID, E]) error
	// DispatchEvents dispatches each event to the event bus.
	DispatchEvents func(ctx context.Context, esv golphin.EventStreamVersion[ID, E]) error
}

// Dispatch publishes the stream (and/or its events) to the buses selected by the
// targets mask.
func (c CommandEventStreamCollector[ID, E]) Dispatch(ctx context.Context, esv golphin.EventStreamVersion[ID, E], targets EventDispatchTarget) error {
	if targets&EventStreamBus != 0 {
		if err := c.DispatchStream(ctx, esv); err != nil {
			return err
		}
	}
	if targets&EventBus != 0 {
		if err := c.DispatchEvents(ctx, esv); err != nil {
			return err
		}
	}
	return nil
}
