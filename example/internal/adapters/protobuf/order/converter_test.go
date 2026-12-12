package order

import (
	"context"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/commandbus"
	ordercommand "github.com/gustavogitzel/golphin/example/internal/application/command/order"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/serialization/protobuf"
)

func TestCancelOrderCommandProtobufRoundTrip(t *testing.T) {
	registry, err := NewProtobufConverterRegistry()
	if err != nil {
		t.Fatalf("NewProtobufConverterRegistry: %v", err)
	}
	serializer := protobuf.NewSerializerProvider(registry)
	deserializer := protobuf.NewDeserializerProvider(registry)

	cmd := ordercommand.CancelOrderCommand{
		CommandBase: ordercommand.CommandBase{
			OrderID:   orderdomain.OrderID("order-1"),
			CommandID: commandbus.CommandID("cmd-1"),
			CreatedOn: time.Now().UnixMilli(),
		},
	}

	data, err := serializer.Serialize(context.Background(), cmd)
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	if data.SchemaType != "cancel_order" {
		t.Fatalf("SchemaType = %q, want cancel_order", data.SchemaType)
	}

	var out ordercommand.CancelOrderCommand
	if err := deserializer.Deserialize(context.Background(), data, &out); err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if out.CommandBase.OrderID != cmd.CommandBase.OrderID ||
		out.CommandBase.CommandID != cmd.CommandBase.CommandID ||
		out.CommandBase.CreatedOn != cmd.CommandBase.CreatedOn {
		t.Fatalf("round trip mismatch: got %+v want %+v", out, cmd)
	}
}

func TestOrderEventStreamProtobufRoundTrip(t *testing.T) {
	registry, err := NewProtobufConverterRegistry()
	if err != nil {
		t.Fatalf("NewProtobufConverterRegistry: %v", err)
	}
	serializer := protobuf.NewCollectionSerializerProvider(registry)
	deserializer := protobuf.NewCollectionDeserializerProvider(registry)

	now := time.Now().UnixMilli()
	stream := []orderdomain.OrderEvent{
		orderdomain.OrderCreated{
			OrderEventBase: orderdomain.OrderEventBase{OrderID: "order-1", EventID: "evt-1", OccurredOn: now},
			CustomerID:     "customer-1",
			Amount:         100,
		},
		orderdomain.OrderPaid{
			OrderEventBase: orderdomain.OrderEventBase{OrderID: "order-1", EventID: "evt-2", OccurredOn: now},
			CustomerID:     "customer-1",
		},
		orderdomain.OrderCancelled{
			OrderEventBase: orderdomain.OrderEventBase{OrderID: "order-2", EventID: "evt-3", OccurredOn: now},
			CustomerID:     "customer-2",
		},
	}

	data, err := serializer.SerializeCollection(context.Background(), stream)
	if err != nil {
		t.Fatalf("SerializeCollection: %v", err)
	}

	var out []orderdomain.OrderEvent
	if err := deserializer.DeserializeCollection(context.Background(), data, &out); err != nil {
		t.Fatalf("DeserializeCollection: %v", err)
	}
	if len(out) != len(stream) {
		t.Fatalf("length mismatch: got %d want %d", len(out), len(stream))
	}
	for i := range stream {
		if out[i].EventID() != stream[i].EventID() {
			t.Fatalf("event %d id mismatch: got %s want %s", i, out[i].EventID(), stream[i].EventID())
		}
		if out[i].AggregateID() != stream[i].AggregateID() {
			t.Fatalf("event %d aggregate id mismatch", i)
		}
	}
	if got := out[0].(orderdomain.OrderCreated).Amount; got != 100 {
		t.Fatalf("created amount = %d, want 100", got)
	}
	if _, ok := out[2].(orderdomain.OrderCancelled); !ok {
		t.Fatalf("event 2 = %T, want OrderCancelled", out[2])
	}
}
