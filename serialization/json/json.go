package json

import (
	"context"
	stdjson "encoding/json"
	"fmt"
	"reflect"

	"github.com/gustavogitzel/golphin/serialization"
)

// SerializerProvider is a serialization.SerializerProvider for Jackson (JSON).
// It resolves the converter by the domain value's type, projects it to its JSON
// representation, and marshals it.
type SerializerProvider struct {
	registry *ConverterRegistry
}

// NewSerializerProvider builds a Jackson serializer provider from a converter
// registry.
func NewSerializerProvider(registry *ConverterRegistry) *SerializerProvider {
	return &SerializerProvider{registry: registry}
}

// Encoding returns JSON.
func (SerializerProvider) Encoding() serialization.Encoding { return serialization.JSON }

// Provider returns JACKSON.
func (SerializerProvider) Provider() serialization.Provider { return serialization.JACKSON }

// Serialize projects v via its converter and marshals it to JSON.
func (p *SerializerProvider) Serialize(_ context.Context, v any) (serialization.SerializedData, error) {
	return serialize(p.registry, v)
}

// CollectionSerializerProvider is a serialization.CollectionSerializerProvider
// for Jackson.
type CollectionSerializerProvider struct {
	registry *ConverterRegistry
}

// NewCollectionSerializerProvider builds a Jackson collection serializer.
func NewCollectionSerializerProvider(registry *ConverterRegistry) *CollectionSerializerProvider {
	return &CollectionSerializerProvider{registry: registry}
}

// Encoding returns JSON.
func (CollectionSerializerProvider) Encoding() serialization.Encoding { return serialization.JSON }

// Provider returns JACKSON.
func (CollectionSerializerProvider) Provider() serialization.Provider { return serialization.JACKSON }

// SerializeCollection serializes a slice via its collection converter.
func (p *CollectionSerializerProvider) SerializeCollection(ctx context.Context, values any) (serialization.SerializedData, error) {
	return serialize(p.registry, values)
}

func serialize(registry *ConverterRegistry, v any) (serialization.SerializedData, error) {
	converter, err := registry.findSerializerConverter(v)
	if err != nil {
		return serialization.SerializedData{}, err
	}
	schemaValue, err := converter.toSchema(v)
	if err != nil {
		return serialization.SerializedData{}, err
	}
	data, err := stdjson.Marshal(schemaValue)
	if err != nil {
		return serialization.SerializedData{}, serialization.SerializerError{ID: fmt.Sprintf("%T", v), Cause: err}
	}
	return serialization.SerializedData{
		Data:       data,
		Encoding:   serialization.JSON,
		Provider:   serialization.JACKSON,
		SchemaType: converter.schemaType(),
	}, nil
}

// DeserializerProvider is a serialization.DeserializerProvider for Jackson.
type DeserializerProvider struct {
	registry *ConverterRegistry
}

// NewDeserializerProvider builds a Jackson deserializer provider.
func NewDeserializerProvider(registry *ConverterRegistry) *DeserializerProvider {
	return &DeserializerProvider{registry: registry}
}

// Encoding returns JSON.
func (DeserializerProvider) Encoding() serialization.Encoding { return serialization.JSON }

// Provider returns JACKSON.
func (DeserializerProvider) Provider() serialization.Provider { return serialization.JACKSON }

// Deserialize unmarshals the JSON into the Avro representation and projects it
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
// for Jackson.
type CollectionDeserializerProvider struct {
	registry *ConverterRegistry
}

// NewCollectionDeserializerProvider builds a Jackson collection deserializer.
func NewCollectionDeserializerProvider(registry *ConverterRegistry) *CollectionDeserializerProvider {
	return &CollectionDeserializerProvider{registry: registry}
}

// Encoding returns JSON.
func (CollectionDeserializerProvider) Encoding() serialization.Encoding { return serialization.JSON }

// Provider returns JACKSON.
func (CollectionDeserializerProvider) Provider() serialization.Provider { return serialization.JACKSON }

// DeserializeCollection unmarshals a JSON slice via its collection converter.
func (p *CollectionDeserializerProvider) DeserializeCollection(ctx context.Context, data serialization.SerializedData, target any) error {
	return deserialize(p.registry, data, target)
}

func deserialize(registry *ConverterRegistry, data serialization.SerializedData, target any) error {
	if data.Encoding != serialization.JSON || data.Provider != serialization.JACKSON {
		return serialization.DeserializerMismatchError{
			ExpectedEncoding: serialization.JSON,
			ExpectedProvider: serialization.JACKSON,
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
// concrete converter by the schema type, unmarshals into the concrete value,
// and assigns it to the interface target.
func deserializeInterface(registry *ConverterRegistry, data serialization.SerializedData, target any) error {
	if data.Encoding != serialization.JSON || data.Provider != serialization.JACKSON {
		return serialization.DeserializerMismatchError{
			ExpectedEncoding: serialization.JSON,
			ExpectedProvider: serialization.JACKSON,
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
