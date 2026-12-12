package order

import (
	"time"

	"github.com/gustavogitzel/golphin"
)

// OrderEvent is the sealed union of Order domain events. Each variant carries
// its own attributes, supports immutable metadata appends (via
// golphin.MutableMetadataEvent), and derives the aggregate's next state via its
// own Mutate (open/closed — the aggregate delegates, never switches on type).
type OrderEvent interface {
	golphin.MutableMetadataEvent[OrderEvent]
	Mutate(Order) Order
}

// OrderEventBase holds the shared event fields and is embedded by each concrete
// event. hamba/avro flattens anonymous embedded structs, so the concrete events
// serialize flat (orderId/eventId/occurredOn + their own fields). Metadata
// carries cross-cutting tags like "internalized" and is serialized as an Avro
// map.
type OrderEventBase struct {
	OrderID    OrderID           `avro:"orderId"`
	EventID    golphin.EventID   `avro:"eventId"`
	OccurredOn int64             `avro:"occurredOn"`
	Metadata   map[string]string `avro:"metadata"`
}

// OrderCreated is emitted when an order is created.
type OrderCreated struct {
	OrderEventBase
	CustomerID CustomerID `avro:"customerId"`
	Amount     int        `avro:"amount"`
}

func (e OrderCreated) AggregateID() golphin.AggregateID { return e.OrderID }
func (e OrderCreated) EventID() golphin.EventID         { return e.OrderEventBase.EventID }
func (e OrderCreated) OccurredOn() time.Time            { return time.UnixMilli(e.OrderEventBase.OccurredOn) }
func (e OrderCreated) Metadata() map[string]string      { return e.OrderEventBase.Metadata }

func (e OrderCreated) AppendMetadata(key, value string) OrderEvent {
	e.OrderEventBase.Metadata = appendEventMetadata(e.OrderEventBase.Metadata, key, value)
	return e
}

func (e OrderCreated) Mutate(o Order) Order {
	return Order{changes: o.changes, OrderID: e.OrderID, CustomerID: e.CustomerID, Status: "created", Amount: e.Amount}
}

// NewOrderCreated builds an OrderCreated with a fresh event id and timestamp.
func NewOrderCreated(orderID OrderID, customerID CustomerID, amount int) OrderEvent {
	return OrderCreated{
		OrderEventBase: OrderEventBase{
			OrderID:    orderID,
			EventID:    golphin.NewEventID(),
			OccurredOn: time.Now().UnixMilli(),
		},
		CustomerID: customerID,
		Amount:     amount,
	}
}

// OrderPaid is emitted when an order is paid.
type OrderPaid struct {
	OrderEventBase
	CustomerID CustomerID `avro:"customerId"`
}

func (e OrderPaid) AggregateID() golphin.AggregateID { return e.OrderID }
func (e OrderPaid) EventID() golphin.EventID         { return e.OrderEventBase.EventID }
func (e OrderPaid) OccurredOn() time.Time            { return time.UnixMilli(e.OrderEventBase.OccurredOn) }
func (e OrderPaid) Metadata() map[string]string      { return e.OrderEventBase.Metadata }

func (e OrderPaid) AppendMetadata(key, value string) OrderEvent {
	e.OrderEventBase.Metadata = appendEventMetadata(e.OrderEventBase.Metadata, key, value)
	return e
}

func (e OrderPaid) Mutate(o Order) Order {
	o.Status = "paid"
	return o
}

// NewOrderPaid builds an OrderPaid with a fresh event id and timestamp.
func NewOrderPaid(orderID OrderID, customerID CustomerID) OrderEvent {
	return OrderPaid{
		OrderEventBase: OrderEventBase{
			OrderID:    orderID,
			EventID:    golphin.NewEventID(),
			OccurredOn: time.Now().UnixMilli(),
		},
		CustomerID: customerID,
	}
}

// OrderCancelled is emitted when an order is cancelled.
type OrderCancelled struct {
	OrderEventBase
	CustomerID CustomerID `avro:"customerId"`
}

func (e OrderCancelled) AggregateID() golphin.AggregateID { return e.OrderID }
func (e OrderCancelled) EventID() golphin.EventID         { return e.OrderEventBase.EventID }
func (e OrderCancelled) OccurredOn() time.Time            { return time.UnixMilli(e.OrderEventBase.OccurredOn) }
func (e OrderCancelled) Metadata() map[string]string      { return e.OrderEventBase.Metadata }

func (e OrderCancelled) AppendMetadata(key, value string) OrderEvent {
	e.OrderEventBase.Metadata = appendEventMetadata(e.OrderEventBase.Metadata, key, value)
	return e
}

func (e OrderCancelled) Mutate(o Order) Order {
	o.Status = "cancelled"
	return o
}

// NewOrderCancelled builds an OrderCancelled with a fresh event id and timestamp.
func NewOrderCancelled(orderID OrderID, customerID CustomerID) OrderEvent {
	return OrderCancelled{
		OrderEventBase: OrderEventBase{
			OrderID:    orderID,
			EventID:    golphin.NewEventID(),
			OccurredOn: time.Now().UnixMilli(),
		},
		CustomerID: customerID,
	}
}

// appendEventMetadata returns a copy of metadata with the given key/value
// appended, leaving the original untouched (immutable append).
func appendEventMetadata(metadata map[string]string, key, value string) map[string]string {
	out := make(map[string]string, len(metadata)+1)
	for k, v := range metadata {
		out[k] = v
	}
	out[key] = value
	return out
}

// Compile-time interface compliance.
var (
	_ golphin.Event                            = OrderCreated{}
	_ golphin.Event                            = OrderPaid{}
	_ golphin.Event                            = OrderCancelled{}
	_ golphin.MutableMetadataEvent[OrderEvent] = OrderCreated{}
	_ golphin.MutableMetadataEvent[OrderEvent] = OrderPaid{}
	_ golphin.MutableMetadataEvent[OrderEvent] = OrderCancelled{}
)
