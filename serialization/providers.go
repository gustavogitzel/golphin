package serialization

import "fmt"

// Providers bundles the serialization providers consumed by the
// auto-configuration. Value and collection (de)serializers are held as slices
// so a single application can mix technologies per store/bus/publisher (e.g.
// Avro events and Jackson commands, or a JSON S3 secondary store); they are
// resolved by (encoding, provider). The schema compatibility provider is
// singular because it backs the schema store, which uses a single technology.
type Providers struct {
	Serializers             []SerializerProvider
	Deserializers           []DeserializerProvider
	CollectionSerializers   []CollectionSerializerProvider
	CollectionDeserializers []CollectionDeserializerProvider
	Compatibility           SchemaCompatibilityProvider
}

// SerializerFor resolves the value serializer provider for the given encoding
// and provider.
func (p Providers) SerializerFor(encoding Encoding, provider Provider) (SerializerProvider, error) {
	for _, s := range p.Serializers {
		if s.Encoding() == encoding && s.Provider() == provider {
			return s, nil
		}
	}
	return nil, fmt.Errorf("serializer provider not found for encoding %q and provider %q", encoding, provider)
}

// CollectionSerializerFor resolves the collection serializer provider for the
// given encoding and provider.
func (p Providers) CollectionSerializerFor(encoding Encoding, provider Provider) (CollectionSerializerProvider, error) {
	for _, s := range p.CollectionSerializers {
		if s.Encoding() == encoding && s.Provider() == provider {
			return s, nil
		}
	}
	return nil, fmt.Errorf("collection serializer provider not found for encoding %q and provider %q", encoding, provider)
}

// MergeValue returns a copy of p with the value and collection providers of
// other appended. It is used to combine Avro (primary) and Jackson (secondary)
// providers in one bundle while keeping the primary compatibility provider.
func (p Providers) MergeValue(other Providers) Providers {
	p.Serializers = append(p.Serializers, other.Serializers...)
	p.Deserializers = append(p.Deserializers, other.Deserializers...)
	p.CollectionSerializers = append(p.CollectionSerializers, other.CollectionSerializers...)
	p.CollectionDeserializers = append(p.CollectionDeserializers, other.CollectionDeserializers...)
	return p
}
