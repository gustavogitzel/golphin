package json

import "github.com/gustavogitzel/golphin/serialization"

// NewProviders builds serialization.Providers from a Jackson converter registry
// using JSON encoding.
func NewProviders(registry *ConverterRegistry) serialization.Providers {
	return serialization.Providers{
		Serializers:             []serialization.SerializerProvider{NewSerializerProvider(registry)},
		Deserializers:           []serialization.DeserializerProvider{NewDeserializerProvider(registry)},
		CollectionSerializers:   []serialization.CollectionSerializerProvider{NewCollectionSerializerProvider(registry)},
		CollectionDeserializers: []serialization.CollectionDeserializerProvider{NewCollectionDeserializerProvider(registry)},
		Compatibility:           NewCompatibilityProvider(serialization.JSON),
	}
}
