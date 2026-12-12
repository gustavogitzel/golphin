// Package eventstore bridges the event stream bus with the event store: an
// event stream version is appended to the event store, swallowing concurrency
// errors so replay is idempotent.
package eventstore

import (
	"context"
	"errors"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	estore "github.com/gustavogitzel/golphin/eventstore"
)

// EventStoreEventStreamHandler appends an event stream version to the event
// store. It implements eventbus.EventStreamHandler.
type EventStoreEventStreamHandler[ID golphin.AggregateID, E golphin.Event] struct {
	eventStoreRegistry *estore.EventStoreRegistry
}

// NewEventStoreEventStreamHandler builds an EventStoreEventStreamHandler.
func NewEventStoreEventStreamHandler[ID golphin.AggregateID, E golphin.Event](eventStoreRegistry *estore.EventStoreRegistry) *EventStoreEventStreamHandler[ID, E] {
	return &EventStoreEventStreamHandler[ID, E]{eventStoreRegistry: eventStoreRegistry}
}

// Handle appends the event stream version, swallowing concurrency errors (the
// stream has already been stored).
func (h *EventStoreEventStreamHandler[ID, E]) Handle(ctx context.Context, eventStreamVersion golphin.EventStreamVersion[ID, E]) error {
	err := estore.RegistryAppendToStream[ID, E](ctx, h.eventStoreRegistry, eventStreamVersion)
	if errors.Is(err, golphin.ErrConcurrencyConflict) {
		// it's ok, the event stream has already been stored
		return nil
	}
	return err
}

// Compile-time interface compliance.
var _ eventbus.EventStreamHandler[golphin.AggregateID, golphin.Event] = (*EventStoreEventStreamHandler[golphin.AggregateID, golphin.Event])(nil)
