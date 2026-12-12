package lz4

import (
	"bytes"
	"context"
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
)

func TestCompressRoundTrip(t *testing.T) {
	large := bytes.Repeat([]byte("a"), 10000)

	compressed, err := compress(large)
	if err != nil {
		t.Fatalf("compress: %v", err)
	}
	if len(compressed) >= len(large) {
		t.Fatalf("compressed size = %d, want < %d", len(compressed), len(large))
	}

	decompressed, err := decompress(compressed)
	if err != nil {
		t.Fatalf("decompress: %v", err)
	}
	if !bytes.Equal(decompressed, large) {
		t.Fatal("decompress must round-trip")
	}
}

func TestSerializerMiddlewareRoundTrip(t *testing.T) {
	original := "hello hello hello hello hello hello"

	serializeMW := SerializerMiddleware()
	serialize := serializeMW(func(_ context.Context, v any) (serialization.SerializedData, error) {
		return serialization.SerializedData{Data: []byte(v.(string)), Encoding: serialization.JSON, Provider: serialization.JACKSON}, nil
	})

	data, err := serialize(context.Background(), original)
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	if len(data.TransferEncoding) != 1 || data.TransferEncoding[0] != Lz4 {
		t.Fatalf("TransferEncoding = %v, want [lz4]", data.TransferEncoding)
	}

	deserializeMW := DeserializerMiddleware()
	deserialize := deserializeMW(func(_ context.Context, d serialization.SerializedData, target any) error {
		*(target.(*string)) = string(d.Data)
		return nil
	})

	var out string
	if err := deserialize(context.Background(), data, &out); err != nil {
		t.Fatalf("deserialize: %v", err)
	}
	if out != original {
		t.Fatalf("round-trip = %q, want %q", out, original)
	}
}

func TestCollectionMiddlewareRoundTrip(t *testing.T) {
	serializeMW := CollectionSerializerMiddleware()
	serialize := serializeMW(func(_ context.Context, _ any) (serialization.SerializedData, error) {
		return serialization.SerializedData{Data: []byte("abcabcabcabc"), Encoding: serialization.JSON, Provider: serialization.JACKSON}, nil
	})

	data, err := serialize(context.Background(), []string{"a"})
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	if len(data.TransferEncoding) != 1 {
		t.Fatalf("TransferEncoding = %v, want 1 entry", data.TransferEncoding)
	}

	deserializeMW := CollectionDeserializerMiddleware()
	deserialize := deserializeMW(func(_ context.Context, d serialization.SerializedData, target any) error {
		*(target.(*string)) = string(d.Data)
		return nil
	})

	var out string
	if err := deserialize(context.Background(), data, &out); err != nil {
		t.Fatalf("deserialize: %v", err)
	}
	if out != "abcabcabcabc" {
		t.Fatalf("round-trip = %q", out)
	}
}
