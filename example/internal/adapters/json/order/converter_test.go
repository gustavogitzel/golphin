package order

import (
	"context"
	"reflect"
	"testing"

	"github.com/gustavogitzel/golphin/commandbus"
	ordercommand "github.com/gustavogitzel/golphin/example/internal/application/command/order"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/serialization/json"
)

func TestPayOrderCommandRoundTrip(t *testing.T) {
	registry, err := NewJsonConverterRegistry()
	if err != nil {
		t.Fatalf("NewJsonConverterRegistry: %v", err)
	}
	serializer := json.NewSerializerProvider(registry)
	deserializer := json.NewDeserializerProvider(registry)

	cmd := ordercommand.NewPayOrderCommand(orderdomain.OrderID("order-1"))
	data, err := serializer.Serialize(context.Background(), cmd)
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	if data.SchemaType != "pay_order" {
		t.Fatalf("SchemaType = %q, want pay_order", data.SchemaType)
	}

	var got commandbus.Command
	if err := deserializer.Deserialize(context.Background(), data, &got); err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if reflect.TypeOf(got).String() != reflect.TypeOf(ordercommand.PayOrderCommand{}).String() {
		t.Fatalf("command type = %q, want %q", reflect.TypeOf(got).String(), reflect.TypeOf(ordercommand.PayOrderCommand{}).String())
	}
	if got.AggregateID().String() != "order-1" {
		t.Fatalf("AggregateID = %q, want order-1", got.AggregateID().String())
	}
	if got.CommandID() != cmd.CommandID() {
		t.Fatalf("CommandID = %q, want %q", got.CommandID(), cmd.CommandID())
	}
}

func TestEventStreamRoundTrip(t *testing.T) {
	registry, err := NewJsonConverterRegistry()
	if err != nil {
		t.Fatalf("NewJsonConverterRegistry: %v", err)
	}
	serializer := json.NewCollectionSerializerProvider(registry)
	deserializer := json.NewCollectionDeserializerProvider(registry)

	events := []orderdomain.OrderEvent{
		orderdomain.NewOrderCreated(orderdomain.OrderID("order-1"), orderdomain.CustomerID("customer-1"), 100),
		orderdomain.NewOrderPaid(orderdomain.OrderID("order-1"), orderdomain.CustomerID("customer-1")),
	}

	data, err := serializer.SerializeCollection(context.Background(), events)
	if err != nil {
		t.Fatalf("SerializeCollection: %v", err)
	}
	if data.SchemaType != "order_event_stream" {
		t.Fatalf("SchemaType = %q, want order_event_stream", data.SchemaType)
	}

	var got []orderdomain.OrderEvent
	if err := deserializer.DeserializeCollection(context.Background(), data, &got); err != nil {
		t.Fatalf("DeserializeCollection: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2", len(got))
	}
	if created, ok := got[0].(orderdomain.OrderCreated); !ok || created.Amount != 100 {
		t.Fatalf("got[0] = %#v, want OrderCreated with Amount 100", got[0])
	}
	if _, ok := got[1].(orderdomain.OrderPaid); !ok {
		t.Fatalf("got[1] = %#v, want OrderPaid", got[1])
	}
}
