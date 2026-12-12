package serialization

import (
	"context"
	"testing"
)

func TestBase64MiddlewaresRoundTrip(t *testing.T) {
	serializeMW := Base64SerializerMiddleware()
	serialize := serializeMW(func(_ context.Context, v any) (SerializedData, error) {
		return SerializedData{Data: []byte(v.(string)), Encoding: JSON, Provider: JACKSON}, nil
	})

	data, err := serialize(context.Background(), "hello")
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	if len(data.TransferEncoding) != 1 || data.TransferEncoding[0] != Base64 {
		t.Fatalf("TransferEncoding = %v, want [base64]", data.TransferEncoding)
	}
	if string(data.Data) == "hello" {
		t.Fatal("Data must be base64-encoded")
	}

	deserializeMW := Base64DeserializerMiddleware()
	deserialize := deserializeMW(func(_ context.Context, d SerializedData, target any) error {
		*(target.(*string)) = string(d.Data)
		return nil
	})

	var out string
	if err := deserialize(context.Background(), data, &out); err != nil {
		t.Fatalf("deserialize: %v", err)
	}
	if out != "hello" {
		t.Fatalf("round-trip = %q, want hello", out)
	}
}

func TestBase64CollectionMiddlewaresRoundTrip(t *testing.T) {
	serializeMW := Base64CollectionSerializerMiddleware()
	serialize := serializeMW(func(_ context.Context, v any) (SerializedData, error) {
		return SerializedData{Data: []byte("abc"), Encoding: JSON, Provider: JACKSON}, nil
	})

	data, err := serialize(context.Background(), []string{"a"})
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	if len(data.TransferEncoding) != 1 {
		t.Fatalf("TransferEncoding = %v, want 1 entry", data.TransferEncoding)
	}

	deserializeMW := Base64CollectionDeserializerMiddleware()
	deserialize := deserializeMW(func(_ context.Context, d SerializedData, target any) error {
		*(target.(*string)) = string(d.Data)
		return nil
	})

	var out string
	if err := deserialize(context.Background(), data, &out); err != nil {
		t.Fatalf("deserialize: %v", err)
	}
	if out != "abc" {
		t.Fatalf("round-trip = %q, want abc", out)
	}
}
