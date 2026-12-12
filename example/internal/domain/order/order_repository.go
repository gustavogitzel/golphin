package order

import (
	"github.com/gustavogitzel/golphin/eventsourcing"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

// NewRepository builds the event-sourced repository for the Order aggregate,
// optionally seeded by a snapshot store.
func NewRepository(eventStore *eventstore.EventStoreRegistry, snapshotStore *snapshotstore.SnapshotStoreRegistry) (*eventsourcing.EventSourcedRepository[OrderID, OrderEvent, Order], error) {
	return eventsourcing.NewEventSourcedRepository[OrderID, OrderEvent, Order](
		eventStore,
		snapshotStore,
		zeroOrder,
	)
}

// zeroOrder is the empty root the repository replays events onto. The first
// event (OrderCreated) mutates it into the initial Order, carrying the id.
func zeroOrder() Order { return Order{} }
