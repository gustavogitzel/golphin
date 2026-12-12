// Package order is the Order bounded context's domain: the event-sourced
// aggregate, its events and its identity.
package order

import (
	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventsourcing"
)

// OrderID identifies an order aggregate.
type OrderID string

func (id OrderID) String() string { return string(id) }

// CustomerID identifies the customer that owns an order. It is the lock source
// of the custom order lock (operations on the same customer serialize even
// across different orders).
type CustomerID string

func (id CustomerID) String() string { return string(id) }

// Order is the event-sourced aggregate root. It embeds the pending-changes
// tracker (eventsourcing.Changes, which is NOT serialized) via an unexported
// field and is itself a pure, serializable value — the root IS the snapshot.
type Order struct {
	changes    eventsourcing.Changes[OrderID, OrderEvent]
	OrderID    OrderID    `avro:"orderId"`
	CustomerID CustomerID `avro:"customerId"`
	Status     string     `avro:"status"`
	Amount     int        `avro:"amount"`
}

// ID returns the aggregate identity.
func (o Order) ID() OrderID { return o.OrderID }

// NewOrder builds an empty order for the given id.
func NewOrder(id OrderID) Order { return Order{OrderID: id} }

// Changes returns the embedded pending-changes tracker.
func (o Order) Changes() eventsourcing.Changes[OrderID, OrderEvent] { return o.changes }

// WithChanges returns a copy of the order with the given pending-changes tracker.
func (o Order) WithChanges(c eventsourcing.Changes[OrderID, OrderEvent]) Order {
	o.changes = c
	return o
}

// Mutate derives the next state from an event, delegating to the event's own
// Mutate (open/closed: adding an event never touches this method).
func (o Order) Mutate(event OrderEvent) Order { return event.Mutate(o) }

// Create applies the OrderCreated event (create this order with the customer
// and amount).
func (o Order) Create(customerID CustomerID, amount int) Order {
	return eventsourcing.ApplyChange(o, NewOrderCreated(o.ID(), customerID, amount))
}

// Pay applies the OrderPaid event (pay this order).
func (o Order) Pay() Order {
	return eventsourcing.ApplyChange(o, NewOrderPaid(o.ID(), o.CustomerID))
}

// Cancel applies the OrderCancelled event (cancel this order).
func (o Order) Cancel() Order {
	return eventsourcing.ApplyChange(o, NewOrderCancelled(o.ID(), o.CustomerID))
}

// Compile-time interface compliance.
var (
	_ eventsourcing.EventSourcedAggregate[OrderID, OrderEvent, Order] = Order{}
	_ golphin.AggregateRoot[OrderID]                                  = Order{}
)
