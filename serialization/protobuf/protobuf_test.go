package protobuf_test

import (
	"context"
	"testing"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/gustavogitzel/golphin/serialization/protobuf"
)

type command interface{ CommandType() string }

type createOrder struct{ ID string }

func (createOrder) CommandType() string { return "create_order" }

type payOrder struct{ ID string }

func (payOrder) CommandType() string { return "pay_order" }

// TestPolymorphicDeserialization verifies that a value serialized with a
// schema-type header deserializes into the correct concrete type when the
// target is an interface.
func TestPolymorphicDeserialization(t *testing.T) {
	registry := protobuf.NewConverterRegistry()
	if err := registry.RegisterTyped("create_order", protobuf.NewConverter[createOrder, *wrapperspb.StringValue](
		func(c createOrder) *wrapperspb.StringValue { return wrapperspb.String(c.ID) },
		func(m *wrapperspb.StringValue) createOrder { return createOrder{ID: m.Value} },
	)); err != nil {
		t.Fatalf("register create_order: %v", err)
	}
	if err := registry.RegisterTyped("pay_order", protobuf.NewConverter[payOrder, *wrapperspb.StringValue](
		func(c payOrder) *wrapperspb.StringValue { return wrapperspb.String(c.ID) },
		func(m *wrapperspb.StringValue) payOrder { return payOrder{ID: m.Value} },
	)); err != nil {
		t.Fatalf("register pay_order: %v", err)
	}

	serializer := protobuf.NewSerializerProvider(registry)
	deserializer := protobuf.NewDeserializerProvider(registry)

	data, err := serializer.Serialize(context.Background(), createOrder{ID: "order-1"})
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}

	var out command
	if err := deserializer.Deserialize(context.Background(), data, &out); err != nil {
		t.Fatalf("deserialize interface: %v", err)
	}
	if got := out.CommandType(); got != "create_order" {
		t.Fatalf("command type = %q, want create_order", got)
	}
	if got := out.(createOrder).ID; got != "order-1" {
		t.Fatalf("id = %q, want order-1", got)
	}
}
