package serialization

import (
	"context"
	"fmt"
)

// Deserializer deserializes SerializedData into a target.
type Deserializer interface {
	Deserialize(ctx context.Context, data SerializedData, target any) error
}

// DeserializeFunc is the execution function wrapped by DeserializerMiddleware.
type DeserializeFunc func(ctx context.Context, data SerializedData, target any) error

// DeserializerMiddleware wraps deserialization (middleware). It may transform
// the data (e.g. remove transfer encoding) before delegating to next.
type DeserializerMiddleware func(next DeserializeFunc) DeserializeFunc

type deserializer struct {
	providers   map[providerKey]DeserializerProvider
	middlewares []DeserializerMiddleware
}

// NewDeserializer builds a Deserializer from providers (routed by
// encoding+provider) and middlewares.
func NewDeserializer(providers []DeserializerProvider, middlewares ...DeserializerMiddleware) (Deserializer, error) {
	if len(providers) == 0 {
		return nil, fmt.Errorf("at least one deserializer provider must be registered")
	}
	m := make(map[providerKey]DeserializerProvider, len(providers))
	for _, p := range providers {
		key := providerKey{encoding: p.Encoding(), provider: p.Provider()}
		if _, ok := m[key]; ok {
			return nil, fmt.Errorf("deserializer provider already registered for encoding %q and provider %q", p.Encoding(), p.Provider())
		}
		m[key] = p
	}
	return &deserializer{providers: m, middlewares: middlewares}, nil
}

func (d *deserializer) Deserialize(ctx context.Context, data SerializedData, target any) error {
	execution := DeserializeFunc(func(ctx context.Context, data SerializedData, target any) error {
		p, ok := d.providers[providerKey{encoding: data.Encoding, provider: data.Provider}]
		if !ok {
			return SerializationProviderNotFoundError{Encoding: data.Encoding, Provider: data.Provider}
		}
		return p.Deserialize(ctx, data, target)
	})
	for i := len(d.middlewares) - 1; i >= 0; i-- {
		execution = d.middlewares[i](execution)
	}
	return execution(ctx, data, target)
}
