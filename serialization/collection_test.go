package serialization

import (
	"context"
	"errors"
	"testing"
)

type stubCollectionSerializerProvider struct {
	encoding   Encoding
	provider   Provider
	serialized SerializedData
}

func (p *stubCollectionSerializerProvider) Encoding() Encoding { return p.encoding }
func (p *stubCollectionSerializerProvider) Provider() Provider { return p.provider }
func (p *stubCollectionSerializerProvider) SerializeCollection(context.Context, any) (SerializedData, error) {
	return p.serialized, nil
}

type stubCollectionDeserializerProvider struct {
	encoding Encoding
	provider Provider
	target   any
}

func (p *stubCollectionDeserializerProvider) Encoding() Encoding { return p.encoding }
func (p *stubCollectionDeserializerProvider) Provider() Provider { return p.provider }
func (p *stubCollectionDeserializerProvider) DeserializeCollection(_ context.Context, _ SerializedData, target any) error {
	p.target = target
	return nil
}

func TestNewCollectionSerializer(t *testing.T) {
	want := SerializedData{Data: []byte("payload"), Encoding: JSON, Provider: JACKSON}
	provider := &stubCollectionSerializerProvider{encoding: JSON, provider: JACKSON, serialized: want}

	serializer, err := NewCollectionSerializer(provider)
	if err != nil {
		t.Fatalf("NewCollectionSerializer: %v", err)
	}
	got, err := serializer.SerializeCollection(context.Background(), []string{"a", "b"})
	if err != nil {
		t.Fatalf("SerializeCollection: %v", err)
	}
	if !got.Equal(want) {
		t.Fatalf("SerializeCollection = %+v, want %+v", got, want)
	}
}

func TestNewCollectionSerializerValidation(t *testing.T) {
	if _, err := NewCollectionSerializer(nil); err == nil {
		t.Fatal("nil provider must fail")
	}
}

func TestNewCollectionDeserializer(t *testing.T) {
	jsonProvider := &stubCollectionDeserializerProvider{encoding: JSON, provider: JACKSON}
	avroProvider := &stubCollectionDeserializerProvider{encoding: BINARY, provider: AVRO}

	deserializer, err := NewCollectionDeserializer([]CollectionDeserializerProvider{jsonProvider, avroProvider})
	if err != nil {
		t.Fatalf("NewCollectionDeserializer: %v", err)
	}

	var target any
	if err := deserializer.DeserializeCollection(context.Background(), SerializedData{Encoding: BINARY, Provider: AVRO}, &target); err != nil {
		t.Fatalf("DeserializeCollection: %v", err)
	}
	if avroProvider.target == nil || jsonProvider.target != nil {
		t.Fatal("must route to the avro provider")
	}
}

func TestNewCollectionDeserializerNotFound(t *testing.T) {
	deserializer, _ := NewCollectionDeserializer([]CollectionDeserializerProvider{
		&stubCollectionDeserializerProvider{encoding: JSON, provider: JACKSON},
	})

	err := deserializer.DeserializeCollection(context.Background(), SerializedData{Encoding: BINARY, Provider: AVRO}, new(any))
	var notFound SerializationProviderNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected SerializationProviderNotFoundError, got %v", err)
	}
}
