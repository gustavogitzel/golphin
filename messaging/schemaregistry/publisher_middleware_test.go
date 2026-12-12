package schemaregistry

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/messaging"
	bridge "github.com/gustavogitzel/golphin/messaging/serialization"
	"github.com/gustavogitzel/golphin/serialization"
)

const testDef = `{"type":"record","name":"Test","fields":[]}`

func newFakeSRForPublisher(t *testing.T, fn func(definition serialization.SchemaDefinition, provider SchemaProvider, mode serialization.SchemaCompatibilityMode) int) *fakeSchemaRegistry {
	t.Helper()
	return &fakeSchemaRegistry{
		getSchemaIDFn: func(_ context.Context, _ messaging.Endpoint, definition serialization.SchemaDefinition, provider SchemaProvider, mode serialization.SchemaCompatibilityMode) (int, error) {
			return fn(definition, provider, mode), nil
		},
		closeFn: func() error { return nil },
	}
}

func TestPublisherMiddlewareNoSerializedData(t *testing.T) {
	msg := testMessage([]byte("payload"), messaging.MessageHeader{Name: "custom", Value: "v"})
	sr := newFakeSRForPublisher(t, func(serialization.SchemaDefinition, SchemaProvider, serialization.SchemaCompatibilityMode) int {
		t.Fatal("GetSchemaID should not be called")
		return 0
	})
	mw := SchemaRegistryPublisherMiddleware(sr)

	got, err := runMessageMiddleware(mw, msg)
	if err != nil {
		t.Fatalf("run error = %v", err)
	}
	if !got.Equal(msg) {
		t.Fatalf("message changed unexpectedly: %+v", got)
	}
}

func TestPublisherMiddlewareNoSchemaDefinition(t *testing.T) {
	msg := bridge.SerializedMessage(
		messaging.NewSimpleMessageReference("id", "key"),
		serialization.SerializedData{Data: []byte("payload"), Encoding: serialization.BINARY, Provider: serialization.AVRO},
		messaging.NewMessageHeaders(),
		time.Now(),
	)
	sr := newFakeSRForPublisher(t, func(serialization.SchemaDefinition, SchemaProvider, serialization.SchemaCompatibilityMode) int {
		t.Fatal("GetSchemaID should not be called")
		return 0
	})
	mw := SchemaRegistryPublisherMiddleware(sr)

	got, err := runMessageMiddleware(mw, msg)
	if err != nil {
		t.Fatalf("run error = %v", err)
	}
	if !got.Equal(msg) {
		t.Fatalf("message changed unexpectedly: %+v", got)
	}
}

func TestPublisherMiddlewareUnsupportedProvider(t *testing.T) {
	msg := bridge.SerializedMessage(
		messaging.NewSimpleMessageReference("id", "key"),
		serialization.SerializedData{Data: []byte("payload"), Encoding: serialization.JSON, Provider: serialization.JACKSON, SchemaDefinition: testDef},
		messaging.NewMessageHeaders(),
		time.Now(),
	)
	sr := newFakeSRForPublisher(t, func(serialization.SchemaDefinition, SchemaProvider, serialization.SchemaCompatibilityMode) int {
		t.Fatal("GetSchemaID should not be called")
		return 0
	})
	mw := SchemaRegistryPublisherMiddleware(sr)

	got, err := runMessageMiddleware(mw, msg)
	if err != nil {
		t.Fatalf("run error = %v", err)
	}
	if !got.Equal(msg) {
		t.Fatalf("message changed unexpectedly: %+v", got)
	}
}

func TestPublisherMiddlewareRegistersSchema(t *testing.T) {
	originalPayload := []byte{1, 2, 3}
	msg := bridge.SerializedMessage(
		messaging.NewSimpleMessageReference("id", "key"),
		serialization.SerializedData{Data: originalPayload, Encoding: serialization.BINARY, Provider: serialization.AVRO, SchemaDefinition: testDef},
		messaging.NewMessageHeaders(messaging.MessageHeader{Name: "custom-header", Value: "custom-value"}),
		time.Now(),
	)

	var gotDef serialization.SchemaDefinition
	var gotProvider SchemaProvider
	sr := newFakeSRForPublisher(t, func(definition serialization.SchemaDefinition, provider SchemaProvider, _ serialization.SchemaCompatibilityMode) int {
		gotDef = definition
		gotProvider = provider
		return 123
	})
	mw := SchemaRegistryPublisherMiddleware(sr)

	got, err := runMessageMiddleware(mw, msg)
	if err != nil {
		t.Fatalf("run error = %v", err)
	}

	if !bytes.Equal(got.Payload, writeSchemaID(123, originalPayload)) {
		t.Fatalf("payload = %v, want %v", got.Payload, writeSchemaID(123, originalPayload))
	}
	if gotDef != testDef {
		t.Fatalf("definition = %q, want %q", gotDef, testDef)
	}
	if gotProvider.TypeName() != "AVRO" {
		t.Fatalf("provider type = %q, want AVRO", gotProvider.TypeName())
	}
	// Schema metadata headers removed, custom header preserved.
	for _, name := range excludedHeaders {
		if _, ok := got.Headers.Get(name); ok {
			t.Fatalf("header %q should be removed", name)
		}
	}
	if v, ok := headerValue(t, got, "custom-header"); !ok || v != "custom-value" {
		t.Fatalf("custom-header = %q, %v; want custom-value", v, ok)
	}
}

func TestPublisherMiddlewarePassesCompatibilityMode(t *testing.T) {
	msg := bridge.SerializedMessage(
		messaging.NewSimpleMessageReference("id", "key"),
		serialization.SerializedData{
			Data:                    []byte{1, 2, 3},
			Encoding:                serialization.BINARY,
			Provider:                serialization.AVRO,
			SchemaDefinition:        testDef,
			SchemaCompatibilityMode: serialization.FullTransitive,
		},
		messaging.NewMessageHeaders(),
		time.Now(),
	)

	var gotMode serialization.SchemaCompatibilityMode
	sr := newFakeSRForPublisher(t, func(_ serialization.SchemaDefinition, _ SchemaProvider, mode serialization.SchemaCompatibilityMode) int {
		gotMode = mode
		return 789
	})
	mw := SchemaRegistryPublisherMiddleware(sr)

	if _, err := runMessageMiddleware(mw, msg); err != nil {
		t.Fatalf("run error = %v", err)
	}
	if gotMode != serialization.FullTransitive {
		t.Fatalf("mode = %q, want %q", gotMode, serialization.FullTransitive)
	}
}
