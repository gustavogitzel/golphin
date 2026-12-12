package serialization

import (
	"context"
	"fmt"
)

// CollectionSerializer serializes a collection of values into SerializedData.
type CollectionSerializer interface {
	SerializeCollection(ctx context.Context, values any) (SerializedData, error)
}

// CollectionSerializeFunc is the execution function wrapped by
// CollectionSerializerMiddleware.
type CollectionSerializeFunc func(ctx context.Context, values any) (SerializedData, error)

// CollectionSerializerMiddleware wraps collection serialization (middleware).
type CollectionSerializerMiddleware func(next CollectionSerializeFunc) CollectionSerializeFunc

type collectionSerializer struct {
	provider    CollectionSerializerProvider
	middlewares []CollectionSerializerMiddleware
}

// NewCollectionSerializer builds a CollectionSerializer from a provider and
// middlewares. It fails when the provider is nil, keeping the constructor
// signature symmetric with NewCollectionDeserializer.
func NewCollectionSerializer(provider CollectionSerializerProvider, middlewares ...CollectionSerializerMiddleware) (CollectionSerializer, error) {
	if provider == nil {
		return nil, fmt.Errorf("collection serializer provider is required")
	}
	return &collectionSerializer{provider: provider, middlewares: middlewares}, nil
}

func (s *collectionSerializer) SerializeCollection(ctx context.Context, values any) (SerializedData, error) {
	execution := CollectionSerializeFunc(s.provider.SerializeCollection)
	for i := len(s.middlewares) - 1; i >= 0; i-- {
		execution = s.middlewares[i](execution)
	}
	return execution(ctx, values)
}

// CollectionDeserializer deserializes SerializedData into a target slice.
type CollectionDeserializer interface {
	DeserializeCollection(ctx context.Context, data SerializedData, target any) error
}

// CollectionDeserializeFunc is the execution function wrapped by
// CollectionDeserializerMiddleware.
type CollectionDeserializeFunc func(ctx context.Context, data SerializedData, target any) error

// CollectionDeserializerMiddleware wraps collection deserialization (middleware).
type CollectionDeserializerMiddleware func(next CollectionDeserializeFunc) CollectionDeserializeFunc

type collectionDeserializer struct {
	providers   map[providerKey]CollectionDeserializerProvider
	middlewares []CollectionDeserializerMiddleware
}

// NewCollectionDeserializer builds a CollectionDeserializer from providers
// (routed by encoding+provider) and middlewares.
func NewCollectionDeserializer(providers []CollectionDeserializerProvider, middlewares ...CollectionDeserializerMiddleware) (CollectionDeserializer, error) {
	if len(providers) == 0 {
		return nil, fmt.Errorf("at least one collection deserializer provider must be registered")
	}
	m := make(map[providerKey]CollectionDeserializerProvider, len(providers))
	for _, p := range providers {
		key := providerKey{encoding: p.Encoding(), provider: p.Provider()}
		if _, ok := m[key]; ok {
			return nil, fmt.Errorf("collection deserializer provider already registered for encoding %q and provider %q", p.Encoding(), p.Provider())
		}
		m[key] = p
	}
	return &collectionDeserializer{providers: m, middlewares: middlewares}, nil
}

func (d *collectionDeserializer) DeserializeCollection(ctx context.Context, data SerializedData, target any) error {
	execution := CollectionDeserializeFunc(func(ctx context.Context, data SerializedData, target any) error {
		p, ok := d.providers[providerKey{encoding: data.Encoding, provider: data.Provider}]
		if !ok {
			return SerializationProviderNotFoundError{Encoding: data.Encoding, Provider: data.Provider}
		}
		return p.DeserializeCollection(ctx, data, target)
	})
	for i := len(d.middlewares) - 1; i >= 0; i-- {
		execution = d.middlewares[i](execution)
	}
	return execution(ctx, data, target)
}
