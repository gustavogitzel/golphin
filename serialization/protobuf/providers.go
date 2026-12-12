package protobuf

import "github.com/gustavogitzel/golphin/serialization"

// NewProviders builds the serialization.Providers from a Protobuf converter
// registry using binary encoding.
func NewProviders(registry *ConverterRegistry) serialization.Providers {
	return serialization.Providers{
		Serializers:             []serialization.SerializerProvider{NewSerializerProvider(registry)},
		Deserializers:           []serialization.DeserializerProvider{NewDeserializerProvider(registry)},
		CollectionSerializers:   []serialization.CollectionSerializerProvider{NewCollectionSerializerProvider(registry)},
		CollectionDeserializers: []serialization.CollectionDeserializerProvider{NewCollectionDeserializerProvider(registry)},
		Compatibility:           NewCompatibilityProvider(serialization.BINARY),
	}
}
