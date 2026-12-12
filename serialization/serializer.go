// Package serialization abstracts the encoding of domain payloads: serializers
// and deserializers (value and collection), base64 encoding, compatibility
// checks and schema keys.
package serialization

import (
	"context"
	"fmt"
)

// Serializer serializes a value into SerializedData.
type Serializer interface {
	Serialize(ctx context.Context, v any) (SerializedData, error)
}

// SerializeFunc is the execution function wrapped by SerializerMiddleware.
type SerializeFunc func(ctx context.Context, v any) (SerializedData, error)

// SerializerMiddleware wraps serialization (middleware). The first registered
// middleware is the outermost.
type SerializerMiddleware func(next SerializeFunc) SerializeFunc

type serializer struct {
	provider    SerializerProvider
	middlewares []SerializerMiddleware
}

// NewSerializer builds a Serializer from a provider and middlewares. It fails
// when the provider is nil, keeping the constructor signature symmetric with
// NewDeserializer.
func NewSerializer(provider SerializerProvider, middlewares ...SerializerMiddleware) (Serializer, error) {
	if provider == nil {
		return nil, fmt.Errorf("serializer provider is required")
	}
	return &serializer{provider: provider, middlewares: middlewares}, nil
}

func (s *serializer) Serialize(ctx context.Context, v any) (SerializedData, error) {
	execution := SerializeFunc(s.provider.Serialize)
	for i := len(s.middlewares) - 1; i >= 0; i-- {
		execution = s.middlewares[i](execution)
	}
	return execution(ctx, v)
}
