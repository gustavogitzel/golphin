package avro

import "github.com/gustavogitzel/golphin/serialization"

// NewProviders builds the serialization.Providers from an Avro converter
// registry using binary encoding.
func NewProviders(registry *ConverterRegistry) serialization.Providers {
	return serialization.Providers{
		Serializers:             []serialization.SerializerProvider{NewSerializerProvider(BinaryEncoder{}, registry)},
		Deserializers:           []serialization.DeserializerProvider{NewDeserializerProvider(BinaryEncoder{}, registry)},
		CollectionSerializers:   []serialization.CollectionSerializerProvider{NewCollectionSerializerProvider(BinaryEncoder{}, registry)},
		CollectionDeserializers: []serialization.CollectionDeserializerProvider{NewCollectionDeserializerProvider(BinaryEncoder{}, registry)},
		Compatibility:           NewCompatibilityProvider(serialization.BINARY),
	}
}
