package protobuf

import (
	"context"
	"fmt"
	"reflect"

	"google.golang.org/protobuf/proto"

	"github.com/gustavogitzel/golphin/serialization"
)

// SerializerProvider is a serialization.SerializerProvider for Protobuf. It
// resolves the converter by the domain value's type, projects it to its proto
// message and marshals it (binary encoding).
type SerializerProvider struct {
	registry *ConverterRegistry
}

// NewSerializerProvider builds a Protobuf serializer provider.
func NewSerializerProvider(registry *ConverterRegistry) *SerializerProvider {
	return &SerializerProvider{registry: registry}
}

// Encoding returns BINARY.
func (SerializerProvider) Encoding() serialization.Encoding { return serialization.BINARY }

// Provider returns PROTOBUF.
func (SerializerProvider) Provider() serialization.Provider { return serialization.PROTOBUF }

// Serialize projects v via its converter and marshals it to protobuf.
func (p *SerializerProvider) Serialize(_ context.Context, v any) (serialization.SerializedData, error) {
	return serialize(p.registry, v)
}

// CollectionSerializerProvider is a serialization.CollectionSerializerProvider
// for Protobuf. A collection is a single protobuf message wrapping a `repeated`
// field.
type CollectionSerializerProvider struct {
	registry *ConverterRegistry
}

// NewCollectionSerializerProvider builds a Protobuf collection serializer.
func NewCollectionSerializerProvider(registry *ConverterRegistry) *CollectionSerializerProvider {
	return &CollectionSerializerProvider{registry: registry}
}

// Encoding returns BINARY.
func (CollectionSerializerProvider) Encoding() serialization.Encoding { return serialization.BINARY }

// Provider returns PROTOBUF.
func (CollectionSerializerProvider) Provider() serialization.Provider { return serialization.PROTOBUF }

// SerializeCollection serializes a collection via its collection converter.
func (p *CollectionSerializerProvider) SerializeCollection(ctx context.Context, values any) (serialization.SerializedData, error) {
	return serialize(p.registry, values)
}

func serialize(registry *ConverterRegistry, v any) (serialization.SerializedData, error) {
	converter, err := registry.findSerializerConverter(v)
	if err != nil {
		return serialization.SerializedData{}, err
	}
	msg, err := converter.toProto(v)
	if err != nil {
		return serialization.SerializedData{}, err
	}
	data, err := proto.Marshal(msg)
	if err != nil {
		return serialization.SerializedData{}, serialization.SerializerError{ID: fmt.Sprintf("%T", v), Cause: err}
	}
	return serialization.SerializedData{
		Data:       data,
		Encoding:   serialization.BINARY,
		Provider:   serialization.PROTOBUF,
		SchemaType: converter.schemaType(),
	}, nil
}

// DeserializerProvider is a serialization.DeserializerProvider for Protobuf.
type DeserializerProvider struct {
	registry *ConverterRegistry
}

// NewDeserializerProvider builds a Protobuf deserializer provider.
func NewDeserializerProvider(registry *ConverterRegistry) *DeserializerProvider {
	return &DeserializerProvider{registry: registry}
}

// Encoding returns BINARY.
func (DeserializerProvider) Encoding() serialization.Encoding { return serialization.BINARY }

// Provider returns PROTOBUF.
func (DeserializerProvider) Provider() serialization.Provider { return serialization.PROTOBUF }

// Deserialize unmarshals the protobuf data into the message and projects it
// back to the domain value. When the target is a pointer to an interface
// (polymorphic domain value, e.g. a command), the concrete type is resolved
// from the schema type.
func (p *DeserializerProvider) Deserialize(_ context.Context, data serialization.SerializedData, target any) error {
	if isInterfaceTarget(target) {
		return deserializeInterface(p.registry, data, target)
	}
	return deserialize(p.registry, data, target)
}

// CollectionDeserializerProvider is a serialization.CollectionDeserializerProvider
// for Protobuf.
type CollectionDeserializerProvider struct {
	registry *ConverterRegistry
}

// NewCollectionDeserializerProvider builds a Protobuf collection deserializer.
func NewCollectionDeserializerProvider(registry *ConverterRegistry) *CollectionDeserializerProvider {
	return &CollectionDeserializerProvider{registry: registry}
}

// Encoding returns BINARY.
func (CollectionDeserializerProvider) Encoding() serialization.Encoding { return serialization.BINARY }

// Provider returns PROTOBUF.
func (CollectionDeserializerProvider) Provider() serialization.Provider {
	return serialization.PROTOBUF
}

// DeserializeCollection unmarshals a protobuf collection via its converter.
func (p *CollectionDeserializerProvider) DeserializeCollection(ctx context.Context, data serialization.SerializedData, target any) error {
	return deserialize(p.registry, data, target)
}

func deserialize(registry *ConverterRegistry, data serialization.SerializedData, target any) error {
	if data.Encoding != serialization.BINARY || data.Provider != serialization.PROTOBUF {
		return serialization.DeserializerMismatchError{
			ExpectedEncoding: serialization.BINARY,
			ExpectedProvider: serialization.PROTOBUF,
			ActualEncoding:   data.Encoding,
			ActualProvider:   data.Provider,
		}
	}

	converter, err := registry.findDeserializerConverter(target)
	if err != nil {
		return err
	}
	if err := converter.deserialize(data.Data, target); err != nil {
		return err
	}
	return nil
}

// isInterfaceTarget reports whether target is a pointer to an interface (e.g.
// *commandbus.Command), which requires polymorphic deserialization.
func isInterfaceTarget(target any) bool {
	t := reflect.TypeOf(target)
	return t != nil && t.Kind() == reflect.Ptr && t.Elem().Kind() == reflect.Interface
}

// deserializeInterface deserializes a polymorphic value: it resolves the
// concrete converter by the schema type, unmarshals into the concrete message,
// and assigns it to the interface target.
func deserializeInterface(registry *ConverterRegistry, data serialization.SerializedData, target any) error {
	if data.Encoding != serialization.BINARY || data.Provider != serialization.PROTOBUF {
		return serialization.DeserializerMismatchError{
			ExpectedEncoding: serialization.BINARY,
			ExpectedProvider: serialization.PROTOBUF,
			ActualEncoding:   data.Encoding,
			ActualProvider:   data.Provider,
		}
	}
	converter, err := registry.findDeserializerConverterBySchemaType(data.SchemaType)
	if err != nil {
		return err
	}
	value, err := converter.deserializeValue(data.Data)
	if err != nil {
		return err
	}
	reflect.ValueOf(target).Elem().Set(reflect.ValueOf(value))
	return nil
}

// Compile-time interface compliance.
var (
	_ serialization.SerializerProvider             = (*SerializerProvider)(nil)
	_ serialization.DeserializerProvider           = (*DeserializerProvider)(nil)
	_ serialization.CollectionSerializerProvider   = (*CollectionSerializerProvider)(nil)
	_ serialization.CollectionDeserializerProvider = (*CollectionDeserializerProvider)(nil)
)
