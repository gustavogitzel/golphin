package avro

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
)

type order struct {
	ID    string `avro:"id"`
	Total int    `avro:"total"`
}

const orderSchema = `{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"total","type":"int"}]}`

// orderRegistry builds a schema registry for the order record.
func orderRegistry(t *testing.T) *SchemaVersionRegistry {
	t.Helper()
	registry, err := NewSchemaVersionRegistry(
		"1",
		serialization.BackwardTransitive,
		map[serialization.SchemaVersion]string{"1": orderSchema},
	)
	if err != nil {
		t.Fatalf("NewSchemaVersionRegistry: %v", err)
	}
	return registry
}

func orderSerializerProvider(t *testing.T) *SerializerProvider {
	t.Helper()
	registry := NewConverterRegistry()
	if err := registry.Register(NewIdentityConverter[order](orderRegistry(t))); err != nil {
		t.Fatalf("Register: %v", err)
	}
	return NewSerializerProvider(BinaryEncoder{}, registry)
}

func orderDeserializerProvider(t *testing.T) *DeserializerProvider {
	t.Helper()
	registry := NewConverterRegistry()
	if err := registry.Register(NewIdentityConverter[order](orderRegistry(t))); err != nil {
		t.Fatalf("Register: %v", err)
	}
	return NewDeserializerProvider(BinaryEncoder{}, registry)
}

func TestProviderRoundTrip(t *testing.T) {
	serializer := orderSerializerProvider(t)
	deserializer := orderDeserializerProvider(t)

	data, err := serializer.Serialize(context.Background(), order{ID: "1", Total: 42})
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	if data.Encoding != serialization.BINARY || data.Provider != serialization.AVRO {
		t.Fatalf("data = %+v, want BINARY/AVRO", data)
	}
	if data.SchemaDefinition == "" {
		t.Fatal("SchemaDefinition must be set")
	}
	if data.SchemaCompatibilityMode != serialization.BackwardTransitive {
		t.Fatalf("SchemaCompatibilityMode = %v, want BackwardTransitive", data.SchemaCompatibilityMode)
	}

	var got order
	if err := deserializer.Deserialize(context.Background(), data, &got); err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if got != (order{ID: "1", Total: 42}) {
		t.Fatalf("round-trip = %+v", got)
	}
}

func TestProviderDeserializeMismatch(t *testing.T) {
	deserializer := orderDeserializerProvider(t)
	data := serialization.SerializedData{Encoding: serialization.JSON, Provider: serialization.JACKSON}
	err := deserializer.Deserialize(context.Background(), data, new(order))
	var mismatch serialization.DeserializerMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("expected DeserializerMismatchError, got %v", err)
	}
}

func TestProviderConverterNotFound(t *testing.T) {
	serializer := NewSerializerProvider(BinaryEncoder{}, NewConverterRegistry())
	if _, err := serializer.Serialize(context.Background(), order{ID: "x"}); err == nil {
		t.Fatal("Serialize with no registered converter returned nil error")
	}
}

func TestProviderProjectionConverter(t *testing.T) {
	// Domain type orderDomain is projected to order (the avro DTO).
	type orderDomain struct{ ID, Note string }

	registry := NewConverterRegistry()
	reg := orderRegistry(t)
	err := registry.Register(NewConverter[orderDomain, order](
		func(d orderDomain) order { return order{ID: d.ID} },
		func(o order) orderDomain { return orderDomain{ID: o.ID} },
		reg,
	))
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	serializer := NewSerializerProvider(BinaryEncoder{}, registry)
	deserializer := NewDeserializerProvider(BinaryEncoder{}, registry)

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

func TestProviderSchemaVersionNotFound(t *testing.T) {
	deserializer := orderDeserializerProvider(t)
	data := serialization.SerializedData{
		Encoding:      serialization.BINARY,
		Provider:      serialization.AVRO,
		SchemaVersion: "99",
	}
	err := deserializer.Deserialize(context.Background(), data, new(order))
	var notFound SchemaVersionNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected SchemaVersionNotFoundError, got %v", err)
	}
}

func TestEncoderRejectsJSON(t *testing.T) {
	if _, err := NewEncoder(serialization.JSON); err == nil {
		t.Fatal("NewEncoder(JSON) returned nil error, want unsupported")
	}
	if _, err := NewDecoder(serialization.JSON); err == nil {
		t.Fatal("NewDecoder(JSON) returned nil error, want unsupported")
	}
}

func TestRegistryDuplicateSourceType(t *testing.T) {
	registry := NewConverterRegistry()
	reg := orderRegistry(t)
	if err := registry.Register(NewIdentityConverter[order](reg)); err != nil {
		t.Fatalf("first Register: %v", err)
	}
	if err := registry.Register(NewIdentityConverter[order](reg)); err == nil {
		t.Fatal("duplicate Register returned nil error")
	}
}
