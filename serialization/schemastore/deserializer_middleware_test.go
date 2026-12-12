package schemastore

import (
	"context"
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
)

func TestDeserializerMiddlewareHydrates(t *testing.T) {
	store := newFakeStore()
	store.schemas[testKey()] = "stored-definition"

	var received serialization.SchemaDefinition
	wrapped := SchemaStoreDeserializerMiddleware(store)(serialization.DeserializeFunc(func(_ context.Context, data serialization.SerializedData, target any) error {
		received = data.SchemaDefinition
		return nil
	}))

	data := serialization.SerializedData{
		Encoding:      serialization.JSON,
		Provider:      serialization.JACKSON,
		SchemaType:    "event",
		SchemaVersion: "1",
	}
	if err := wrapped(context.Background(), data, nil); err != nil {
		t.Fatalf("wrapped Deserialize() error = %v", err)
	}
	if received != "stored-definition" {
		t.Fatalf("SchemaDefinition = %q, want %q", received, "stored-definition")
	}
}

func TestDeserializerMiddlewareSkipsWhenDefinitionPresent(t *testing.T) {
	store := newFakeStore()

	var received serialization.SchemaDefinition
	wrapped := SchemaStoreDeserializerMiddleware(store)(serialization.DeserializeFunc(func(_ context.Context, data serialization.SerializedData, target any) error {
		received = data.SchemaDefinition
		return nil
	}))

	data := fullSchemaData() // already carries a definition
	if err := wrapped(context.Background(), data, nil); err != nil {
		t.Fatalf("wrapped Deserialize() error = %v", err)
	}
	if received != "definition" {
		t.Fatalf("SchemaDefinition = %q, want unchanged %q", received, "definition")
	}
}

func TestDeserializerMiddlewareSkipsWhenNotFound(t *testing.T) {
	store := newFakeStore() // empty

	var received serialization.SchemaDefinition
	wrapped := SchemaStoreDeserializerMiddleware(store)(serialization.DeserializeFunc(func(_ context.Context, data serialization.SerializedData, target any) error {
		received = data.SchemaDefinition
		return nil
	}))

	data := serialization.SerializedData{
		Encoding:      serialization.JSON,
		Provider:      serialization.JACKSON,
		SchemaType:    "event",
		SchemaVersion: "1",
	}
	if err := wrapped(context.Background(), data, nil); err != nil {
		t.Fatalf("wrapped Deserialize() error = %v (missing schema must not fail)", err)
	}
	if received != "" {
		t.Fatalf("SchemaDefinition = %q, want empty", received)
	}
}

func TestDeserializerMiddlewareSkipsWithoutTypeOrVersion(t *testing.T) {
	store := newFakeStore()
	store.schemas[testKey()] = "stored-definition"

	var received serialization.SchemaDefinition
	wrapped := SchemaStoreDeserializerMiddleware(store)(serialization.DeserializeFunc(func(_ context.Context, data serialization.SerializedData, target any) error {
		received = data.SchemaDefinition
		return nil
	}))

	data := serialization.SerializedData{
		Encoding: serialization.JSON,
		Provider: serialization.JACKSON,
		// no schema type nor version
	}
	if err := wrapped(context.Background(), data, nil); err != nil {
		t.Fatalf("wrapped Deserialize() error = %v", err)
	}
	if received != "" {
		t.Fatalf("SchemaDefinition = %q, want empty", received)
	}
}

func TestCollectionDeserializerMiddlewareHydrates(t *testing.T) {
	store := newFakeStore()
	store.schemas[testKey()] = "stored-definition"

	var received serialization.SchemaDefinition
	wrapped := SchemaStoreCollectionDeserializerMiddleware(store)(serialization.CollectionDeserializeFunc(func(_ context.Context, data serialization.SerializedData, target any) error {
		received = data.SchemaDefinition
		return nil
	}))

	data := serialization.SerializedData{
		Encoding:      serialization.JSON,
		Provider:      serialization.JACKSON,
		SchemaType:    "event",
		SchemaVersion: "1",
	}
	if err := wrapped(context.Background(), data, nil); err != nil {
		t.Fatalf("wrapped DeserializeCollection() error = %v", err)
	}
	if received != "stored-definition" {
		t.Fatalf("SchemaDefinition = %q, want %q", received, "stored-definition")
	}
}
