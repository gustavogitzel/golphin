package json

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
)

type order struct {
	ID    string `json:"id"`
	Total int    `json:"total"`
}

func orderRegistry(t *testing.T) *ConverterRegistry {
	t.Helper()
	registry := NewConverterRegistry()
	if err := registry.Register(NewIdentityConverter[order]()); err != nil {
		t.Fatalf("Register: %v", err)
	}
	return registry
}

func TestSerializerRoundTrip(t *testing.T) {
	serializer := NewSerializerProvider(orderRegistry(t))
	deserializer := NewDeserializerProvider(orderRegistry(t))

	data, err := serializer.Serialize(context.Background(), order{ID: "1", Total: 42})
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	if data.Encoding != serialization.JSON || data.Provider != serialization.JACKSON {
		t.Fatalf("data = %+v, want JSON/JACKSON", data)
	}

	var got order
	if err := deserializer.Deserialize(context.Background(), data, &got); err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if got != (order{ID: "1", Total: 42}) {
		t.Fatalf("round-trip = %+v, want %+v", got, order{ID: "1", Total: 42})
	}
}

func TestDeserializeMismatch(t *testing.T) {
	provider := NewDeserializerProvider(orderRegistry(t))
	data := serialization.SerializedData{Encoding: serialization.BINARY, Provider: serialization.AVRO}
	err := provider.Deserialize(context.Background(), data, new(order))
	var mismatch serialization.DeserializerMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("expected DeserializerMismatchError, got %v", err)
	}
}

func TestDeserializeInvalidJSON(t *testing.T) {
	deserializer := NewDeserializerProvider(orderRegistry(t))
	data := serialization.SerializedData{
		Encoding: serialization.JSON,
		Provider: serialization.JACKSON,
		Data:     []byte("{invalid"),
	}
	err := deserializer.Deserialize(context.Background(), data, new(order))
	var serErr serialization.DeserializerError
	if !errors.As(err, &serErr) {
		t.Fatalf("expected DeserializerError, got %v", err)
	}
}

func TestConverterNotFound(t *testing.T) {
	serializer := NewSerializerProvider(NewConverterRegistry())
	if _, err := serializer.Serialize(context.Background(), order{ID: "1"}); err == nil {
		t.Fatal("Serialize with no registered converter returned nil error")
	}
}

func TestProjectionConverter(t *testing.T) {
	type orderDomain struct{ ID, Note string }

	registry := NewConverterRegistry()
	if err := registry.Register(NewConverter[orderDomain, order](
		func(d orderDomain) order { return order{ID: d.ID} },
		func(o order) orderDomain { return orderDomain{ID: o.ID} },
	)); err != nil {
		t.Fatalf("Register: %v", err)
	}

	serializer := NewSerializerProvider(registry)
	deserializer := NewDeserializerProvider(registry)

	data, err := serializer.Serialize(context.Background(), orderDomain{ID: "1", Note: "ignored"})
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	var got orderDomain
	if err := deserializer.Deserialize(context.Background(), data, &got); err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if got.ID != "1" {
		t.Fatalf("round-trip = %+v", got)
	}
}

func TestCollectionRoundTrip(t *testing.T) {
	registry := NewConverterRegistry()
	if err := registry.Register(NewIdentityConverter[[]order]()); err != nil {
		t.Fatalf("Register: %v", err)
	}
	serializer := NewCollectionSerializerProvider(registry)
	deserializer := NewCollectionDeserializerProvider(registry)

	data, err := serializer.SerializeCollection(context.Background(), []order{{ID: "1"}, {ID: "2"}})
	if err != nil {
		t.Fatalf("SerializeCollection: %v", err)
	}

	var got []order
	if err := deserializer.DeserializeCollection(context.Background(), data, &got); err != nil {
		t.Fatalf("DeserializeCollection: %v", err)
	}
	if len(got) != 2 || got[0].ID != "1" || got[1].ID != "2" {
		t.Fatalf("round-trip = %+v", got)
	}
}

func TestCollectionDeserializeInvalidJSON(t *testing.T) {
	registry := NewConverterRegistry()
	if err := registry.Register(NewIdentityConverter[[]order]()); err != nil {
		t.Fatalf("Register: %v", err)
	}
	deserializer := NewCollectionDeserializerProvider(registry)
	data := serialization.SerializedData{
		Encoding: serialization.JSON,
		Provider: serialization.JACKSON,
		Data:     []byte("{bad"),
	}
	err := deserializer.DeserializeCollection(context.Background(), data, new([]order))
	var serErr serialization.DeserializerError
	if !errors.As(err, &serErr) {
		t.Fatalf("expected DeserializerError, got %v", err)
	}
}

// command is a polymorphic target for the interface-target deserialization test.
type command interface{ CommandName() string }

type payCommand struct {
	ID string `json:"id"`
}

func (payCommand) CommandName() string { return "pay" }

func TestPolymorphicDeserialization(t *testing.T) {
	registry := NewConverterRegistry()
	if err := registry.RegisterTyped("pay", NewIdentityConverter[payCommand]()); err != nil {
		t.Fatalf("RegisterTyped: %v", err)
	}

	serializer := NewSerializerProvider(registry)
	deserializer := NewDeserializerProvider(registry)

	data, err := serializer.Serialize(context.Background(), payCommand{ID: "1"})
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	if data.SchemaType != "pay" {
		t.Fatalf("SchemaType = %q, want pay", data.SchemaType)
	}

	var cmd command
	if err := deserializer.Deserialize(context.Background(), data, &cmd); err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if cmd.CommandName() != "pay" {
		t.Fatalf("command = %v, want pay", cmd)
	}
	if cmd.(payCommand).ID != "1" {
		t.Fatalf("command id = %q, want 1", cmd.(payCommand).ID)
	}
}

func TestProviderIdentity(t *testing.T) {
	providers := []struct {
		encoding serialization.Encoding
		provider serialization.Provider
	}{
		{(SerializerProvider{}).Encoding(), (SerializerProvider{}).Provider()},
		{(DeserializerProvider{}).Encoding(), (DeserializerProvider{}).Provider()},
		{(CollectionSerializerProvider{}).Encoding(), (CollectionSerializerProvider{}).Provider()},
		{(CollectionDeserializerProvider{}).Encoding(), (CollectionDeserializerProvider{}).Provider()},
	}
	for _, p := range providers {
		if p.encoding != serialization.JSON || p.provider != serialization.JACKSON {
			t.Fatalf("provider identity = %v/%v, want JSON/JACKSON", p.encoding, p.provider)
		}
	}
}

// Compile-time interface compliance.
var (
	_ serialization.SerializerProvider             = (*SerializerProvider)(nil)
	_ serialization.DeserializerProvider           = (*DeserializerProvider)(nil)
	_ serialization.CollectionSerializerProvider   = (*CollectionSerializerProvider)(nil)
	_ serialization.CollectionDeserializerProvider = (*CollectionDeserializerProvider)(nil)
)
