package serialization

import (
	"context"
	"errors"
	"testing"
)

// --- stubs ---

type stubSerializerProvider struct {
	encoding   Encoding
	provider   Provider
	serialized SerializedData
	err        error
}

func (p *stubSerializerProvider) Encoding() Encoding { return p.encoding }
func (p *stubSerializerProvider) Provider() Provider { return p.provider }
func (p *stubSerializerProvider) Serialize(context.Context, any) (SerializedData, error) {
	if p.err != nil {
		return SerializedData{}, p.err
	}
	return p.serialized, nil
}

type stubDeserializerProvider struct {
	encoding Encoding
	provider Provider
	target   any
	err      error
}

func (p *stubDeserializerProvider) Encoding() Encoding { return p.encoding }
func (p *stubDeserializerProvider) Provider() Provider { return p.provider }
func (p *stubDeserializerProvider) Deserialize(_ context.Context, _ SerializedData, target any) error {
	p.target = target
	return p.err
}

func TestNewSerializerSerialize(t *testing.T) {
	want := SerializedData{Data: []byte("payload"), Encoding: JSON, Provider: JACKSON}
	provider := &stubSerializerProvider{encoding: JSON, provider: JACKSON, serialized: want}

	serializer, err := NewSerializer(provider)
	if err != nil {
		t.Fatalf("NewSerializer: %v", err)
	}
	got, err := serializer.Serialize(context.Background(), "v")
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	if !got.Equal(want) {
		t.Fatalf("Serialize = %+v, want %+v", got, want)
	}
}

func TestNewSerializerMiddleware(t *testing.T) {
	provider := &stubSerializerProvider{encoding: JSON, provider: JACKSON, serialized: SerializedData{Data: []byte("abc")}}

	var calls int
	middleware := func(next SerializeFunc) SerializeFunc {
		return func(ctx context.Context, v any) (SerializedData, error) {
			calls++
			return next(ctx, v)
		}
	}

	serializer, err := NewSerializer(provider, middleware, middleware)
	if err != nil {
		t.Fatalf("NewSerializer: %v", err)
	}
	if _, err := serializer.Serialize(context.Background(), "v"); err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	if calls != 2 {
		t.Fatalf("middleware calls = %d, want 2", calls)
	}
}

func TestNewDeserializerRoutes(t *testing.T) {
	jsonProvider := &stubDeserializerProvider{encoding: JSON, provider: JACKSON}
	avroProvider := &stubDeserializerProvider{encoding: BINARY, provider: AVRO}

	deserializer, err := NewDeserializer([]DeserializerProvider{jsonProvider, avroProvider})
	if err != nil {
		t.Fatalf("NewDeserializer: %v", err)
	}

	var target any
	data := SerializedData{Encoding: BINARY, Provider: AVRO}
	if err := deserializer.Deserialize(context.Background(), data, &target); err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if avroProvider.target == nil || jsonProvider.target != nil {
		t.Fatal("must route to the avro provider")
	}
}

func TestNewDeserializerNotFound(t *testing.T) {
	deserializer, _ := NewDeserializer([]DeserializerProvider{
		&stubDeserializerProvider{encoding: JSON, provider: JACKSON},
	})

	data := SerializedData{Encoding: BINARY, Provider: AVRO}
	err := deserializer.Deserialize(context.Background(), data, new(any))
	var notFound SerializationProviderNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected SerializationProviderNotFoundError, got %v", err)
	}
}

func TestNewSerializerValidation(t *testing.T) {
	if _, err := NewSerializer(nil); err == nil {
		t.Fatal("nil provider must fail")
	}
}

func TestNewDeserializerValidation(t *testing.T) {
	if _, err := NewDeserializer(nil); err == nil {
		t.Fatal("empty providers must fail")
	}
	if _, err := NewDeserializer([]DeserializerProvider{
		&stubDeserializerProvider{encoding: JSON, provider: JACKSON},
		&stubDeserializerProvider{encoding: JSON, provider: JACKSON},
	}); err == nil {
		t.Fatal("duplicate provider must fail")
	}
}

func TestNewDeserializerMiddlewareTransformsData(t *testing.T) {
	called := false
	provider := &stubDeserializerProvider{encoding: JSON, provider: JACKSON}
	deserializer, _ := NewDeserializer([]DeserializerProvider{provider},
		func(next DeserializeFunc) DeserializeFunc {
			return func(ctx context.Context, data SerializedData, target any) error {
				called = true
				return next(ctx, data, target)
			}
		},
	)

	data := SerializedData{Encoding: JSON, Provider: JACKSON, Data: []byte("x")}
	if err := deserializer.Deserialize(context.Background(), data, new(any)); err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if !called {
		t.Fatal("middleware must be called")
	}
}
