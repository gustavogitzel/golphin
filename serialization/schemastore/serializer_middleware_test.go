package schemastore

import (
	"context"
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
)

func fullSchemaData() serialization.SerializedData {
	return serialization.SerializedData{
		Data:                    []byte("payload"),
		Encoding:                serialization.JSON,
		Provider:                serialization.JACKSON,
		SchemaType:              "event",
		SchemaVersion:           "1",
		SchemaDefinition:        "definition",
		SchemaCompatibilityMode: serialization.BackwardTransitive,
	}
}

func TestSerializerMiddlewareRegistersFullSchema(t *testing.T) {
	store := newFakeStore()
	wrapped := SchemaStoreSerializerMiddleware(store)(serialization.SerializeFunc(func(_ context.Context, v any) (serialization.SerializedData, error) {
		return fullSchemaData(), nil
	}))

	data, err := wrapped(context.Background(), "value")
	if err != nil {
		t.Fatalf("wrapped Serialize() error = %v", err)
	}
	if data.SchemaDefinition != "definition" {
		t.Fatalf("data mutated unexpectedly: %+v", data)
	}
	if len(store.registered) != 1 {
		t.Fatalf("registered = %d, want 1", len(store.registered))
	}
	r := store.registered[0]
	if r.key != data.SchemaKey() || r.definition != "definition" || r.mode != serialization.BackwardTransitive {
		t.Fatalf("registered = %+v, want key=%s definition=%q mode=%s", r, data.SchemaKey(), "definition", serialization.BackwardTransitive)
	}
}

func TestSerializerMiddlewareSkipsIncompleteSchema(t *testing.T) {
	store := newFakeStore()
	wrapped := SchemaStoreSerializerMiddleware(store)(serialization.SerializeFunc(func(_ context.Context, v any) (serialization.SerializedData, error) {
		return serialization.SerializedData{
			Encoding:      serialization.JSON,
			Provider:      serialization.JACKSON,
			SchemaType:    "event",
			SchemaVersion: "1",
			// missing definition and compatibility mode
		}, nil
	}))

	if _, err := wrapped(context.Background(), "value"); err != nil {
		t.Fatalf("wrapped Serialize() error = %v", err)
	}
	if len(store.registered) != 0 {
		t.Fatalf("registered = %d, want 0", len(store.registered))
	}
}

func TestCollectionSerializerMiddlewareRegistersFullSchema(t *testing.T) {
	store := newFakeStore()
	wrapped := SchemaStoreCollectionSerializerMiddleware(store)(serialization.CollectionSerializeFunc(func(_ context.Context, values any) (serialization.SerializedData, error) {
		return fullSchemaData(), nil
	}))

	if _, err := wrapped(context.Background(), []string{"a"}); err != nil {
		t.Fatalf("wrapped SerializeCollection() error = %v", err)
	}
	if len(store.registered) != 1 {
		t.Fatalf("registered = %d, want 1", len(store.registered))
	}
}
