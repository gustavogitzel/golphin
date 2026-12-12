package serialization

import "context"

// SerializationProvider identifies a concrete serialization implementation
// (encoding + provider).
type SerializationProvider interface {
	Encoding() Encoding
	Provider() Provider
}

// SerializerProvider serializes a value into SerializedData.
type SerializerProvider interface {
	SerializationProvider
	Serialize(ctx context.Context, v any) (SerializedData, error)
}

// DeserializerProvider deserializes SerializedData into a target.
type DeserializerProvider interface {
	SerializationProvider
	Deserialize(ctx context.Context, data SerializedData, target any) error
}

// CollectionSerializerProvider serializes a collection of values.
type CollectionSerializerProvider interface {
	SerializationProvider
	SerializeCollection(ctx context.Context, values any) (SerializedData, error)
}

// CollectionDeserializerProvider deserializes a collection into a target slice.
type CollectionDeserializerProvider interface {
	SerializationProvider
	DeserializeCollection(ctx context.Context, data SerializedData, target any) error
}

// providerKey routes providers by (encoding, provider).
type providerKey struct {
	encoding Encoding
	provider Provider
}
