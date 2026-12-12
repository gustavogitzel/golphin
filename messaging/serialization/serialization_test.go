package serialization

import (
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/serialization"
)

func TestSerializedMessageHeaders(t *testing.T) {
	now := time.Now()
	data := serialization.SerializedData{
		Data:                    []byte("payload"),
		Encoding:                serialization.JSON,
		Provider:                serialization.JACKSON,
		SchemaType:              "create_order",
		SchemaVersion:           "1",
		SchemaDefinition:        "definition",
		SchemaCompatibilityMode: serialization.BackwardTransitive,
		TransferEncoding:        []string{"lz4", "base64"},
	}
	headers := messaging.NewMessageHeaders(messaging.MessageHeader{Name: "X-Golphin-Aggregate-Id", Value: "order:1"})

	m := SerializedMessage(messaging.NewSimpleMessageReference("cmd1", "order:1"), data, headers, now)

	if m.Ref.ID() != messaging.MessageID("cmd1") {
		t.Fatalf("ref id = %q, want cmd1", m.Ref.ID())
	}
	if !m.Timestamp.Equal(now) {
		t.Fatalf("timestamp = %v, want %v", m.Timestamp, now)
	}

	assertHeader(t, m, SchemaEncodingHeader, "json")
	assertHeader(t, m, SchemaProviderHeader, "jackson")
	assertHeader(t, m, SchemaTypeHeader, "create_order")
	assertHeader(t, m, SchemaVersionHeader, "1")
	assertHeader(t, m, SchemaDefinitionHeader, "definition")
	assertHeader(t, m, SchemaCompatibilityModeHeader, "backward_transitive")
	assertHeader(t, m, SchemaTransferEncodingHeader, "lz4,base64")
	assertHeader(t, m, "X-Golphin-Aggregate-Id", "order:1")
}

func TestSerializedDataRoundTrip(t *testing.T) {
	data := serialization.SerializedData{
		Data:                    []byte("payload"),
		Encoding:                serialization.JSON,
		Provider:                serialization.JACKSON,
		SchemaType:              "create_order",
		SchemaVersion:           "2",
		SchemaCompatibilityMode: serialization.FullTransitive,
		TransferEncoding:        []string{"base64"},
	}
	m := SerializedMessage(messaging.NewSimpleMessageReference("1", "k"), data, messaging.MessageHeaders{}, time.Now())

	got, ok := SerializedDataOf(m)
	if !ok {
		t.Fatal("serialized data should be present")
	}
	if !got.Equal(data) {
		t.Fatalf("serialized data = %+v, want %+v", got, data)
	}
}

func TestSerializedDataOfMissingEncoding(t *testing.T) {
	m := messaging.Message{
		Ref:     messaging.NewSimpleMessageReference("1", "k"),
		Headers: messaging.NewMessageHeaders(messaging.MessageHeader{Name: SchemaProviderHeader, Value: "jackson"}),
	}
	if _, ok := SerializedDataOf(m); ok {
		t.Fatal("serialized data should be absent when encoding is missing")
	}
}

func TestRequiredSerializedDataMissingProvider(t *testing.T) {
	m := messaging.Message{
		Ref:     messaging.NewSimpleMessageReference("1", "k"),
		Headers: messaging.NewMessageHeaders(messaging.MessageHeader{Name: SchemaEncodingHeader, Value: "json"}),
	}
	if _, err := RequiredSerializedData(m); err == nil {
		t.Fatal("expected error when provider is missing")
	}
}

func assertHeader(t *testing.T, m messaging.Message, name, want string) {
	t.Helper()
	h, ok := m.Headers.Get(name)
	if !ok {
		t.Fatalf("header %q missing", name)
	}
	if h.Value != want {
		t.Fatalf("header %q = %q, want %q", name, h.Value, want)
	}
}
