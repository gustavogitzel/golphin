package schemaregistry

import (
	"bytes"
	"context"
	"testing"

	"github.com/gustavogitzel/golphin/messaging"
	bridge "github.com/gustavogitzel/golphin/messaging/serialization"
)

func newFakeSRForSubscriber(parsed ParsedSchema, err error) *fakeSchemaRegistry {
	return &fakeSchemaRegistry{
		getParsedSchemaFn: func(_ context.Context, _ messaging.Endpoint, _ int) (ParsedSchema, error) {
			return parsed, err
		},
		closeFn: func() error { return nil },
	}
}

func TestSubscriberMiddlewarePayloadTooShort(t *testing.T) {
	msg := testMessage([]byte{1, 2, 3, 4})
	sr := newFakeSRForSubscriber(ParsedSchema{}, nil)
	mw := SchemaRegistrySubscriberMiddleware(sr)

	got, err := runMessageMiddleware(mw, msg)
	if err != nil {
		t.Fatalf("run error = %v", err)
	}
	if !got.Equal(msg) {
		t.Fatalf("message changed unexpectedly: %+v", got)
	}
}

func TestSubscriberMiddlewareWrongMagicByte(t *testing.T) {
	msg := testMessage([]byte{1, 0, 0, 0, 123})
	sr := newFakeSRForSubscriber(ParsedSchema{}, nil)
	mw := SchemaRegistrySubscriberMiddleware(sr)

	got, err := runMessageMiddleware(mw, msg)
	if err != nil {
		t.Fatalf("run error = %v", err)
	}
	if !got.Equal(msg) {
		t.Fatalf("message changed unexpectedly: %+v", got)
	}
}

func TestSubscriberMiddlewareResolvesSchema(t *testing.T) {
	originalPayload := []byte{10, 20, 30}
	schemaID := 123
	msg := testMessage(writeSchemaID(schemaID, originalPayload))

	sr := newFakeSRForSubscriber(
		ParsedSchema{
			typeName:         "AVRO",
			schemaType:       "TestSchema",
			schemaDefinition: `{"type":"record","name":"TestSchema","fields":[]}`,
		},
		nil,
	)
	mw := SchemaRegistrySubscriberMiddleware(sr)

	got, err := runMessageMiddleware(mw, msg)
	if err != nil {
		t.Fatalf("run error = %v", err)
	}

	if !bytes.Equal(got.Payload, originalPayload) {
		t.Fatalf("payload = %v, want %v", got.Payload, originalPayload)
	}
	assertHeader(t, got, bridge.SchemaEncodingHeader, "binary")
	assertHeader(t, got, bridge.SchemaProviderHeader, "avro")
	assertHeader(t, got, bridge.SchemaTypeHeader, "TestSchema")
	assertHeader(t, got, bridge.SchemaDefinitionHeader, `{"type":"record","name":"TestSchema","fields":[]}`)
}

func TestSubscriberMiddlewarePreservesHeaders(t *testing.T) {
	schemaID := 789
	msg := testMessage(
		writeSchemaID(schemaID, []byte{70, 80, 90}),
		messaging.MessageHeader{Name: "custom-header", Value: "custom-value"},
	)

	sr := newFakeSRForSubscriber(
		ParsedSchema{
			typeName:         "AVRO",
			schemaType:       "TestSchema",
			schemaDefinition: `{"type":"record","name":"TestSchema","fields":[]}`,
		},
		nil,
	)
	mw := SchemaRegistrySubscriberMiddleware(sr)

	got, err := runMessageMiddleware(mw, msg)
	if err != nil {
		t.Fatalf("run error = %v", err)
	}

	assertHeader(t, got, bridge.SchemaEncodingHeader, "binary")
	assertHeader(t, got, "custom-header", "custom-value")
}

func TestSubscriberMiddlewareUnsupportedProvider(t *testing.T) {
	msg := testMessage(writeSchemaID(111, []byte{1, 2, 3}))

	sr := newFakeSRForSubscriber(ParsedSchema{typeName: "JSON"}, nil)
	mw := SchemaRegistrySubscriberMiddleware(sr)

	_, err := runMessageMiddleware(mw, msg)
	if err == nil {
		t.Fatal("expected error")
	}
	if err.Error() != "schema provider not supported: JSON" {
		t.Fatalf("err = %q, want %q", err.Error(), "schema provider not supported: JSON")
	}
}

func assertHeader(t *testing.T, msg messaging.Message, name, want string) {
	t.Helper()
	h, ok := msg.Headers.Get(name)
	if !ok {
		t.Fatalf("header %q missing", name)
	}
	if h.Value != want {
		t.Fatalf("header %q = %q, want %q", name, h.Value, want)
	}
}
