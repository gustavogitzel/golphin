package avro

import (
	"context"
	"fmt"
	"reflect"
	"sync"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/hamba/avro/v2"
)

// SerializerProvider is a serialization.SerializerProvider for Avro. It resolves
// the converter by the domain value's type, projects it to the Avro
// representation, and encodes it.
type SerializerProvider struct {
	encoder  Encoder
	registry *ConverterRegistry
}

// NewSerializerProvider builds an Avro serializer provider from an encoder and a
// converter registry.
func NewSerializerProvider(encoder Encoder, registry *ConverterRegistry) *SerializerProvider {
	return &SerializerProvider{encoder: encoder, registry: registry}
}

// Encoding returns the encoder's encoding (binary, or json in the future).
func (p *SerializerProvider) Encoding() serialization.Encoding { return p.encoder.Encoding() }

// Provider returns AVRO.
func (p *SerializerProvider) Provider() serialization.Provider { return serialization.AVRO }

// Serialize projects v via its converter and encodes it using the current schema.
func (p *SerializerProvider) Serialize(_ context.Context, v any) (serialization.SerializedData, error) {
	return serialize(p.encoder, p.registry, v)
}

// CollectionSerializerProvider is a serialization.CollectionSerializerProvider
// for Avro (a collection is an Avro array). It shares the encoder and registry
// with the single-value serializer: a collection converter is simply a converter
// whose source type S is a slice.
type CollectionSerializerProvider struct {
	encoder  Encoder
	registry *ConverterRegistry
}

// NewCollectionSerializerProvider builds an Avro collection serializer provider.
func NewCollectionSerializerProvider(encoder Encoder, registry *ConverterRegistry) *CollectionSerializerProvider {
	return &CollectionSerializerProvider{encoder: encoder, registry: registry}
}

// Encoding returns the encoder's encoding.
func (p *CollectionSerializerProvider) Encoding() serialization.Encoding { return p.encoder.Encoding() }

// Provider returns AVRO.
func (p *CollectionSerializerProvider) Provider() serialization.Provider { return serialization.AVRO }

// SerializeCollection serializes a slice via its collection converter.
func (p *CollectionSerializerProvider) SerializeCollection(ctx context.Context, values any) (serialization.SerializedData, error) {
	return serialize(p.encoder, p.registry, values)
}

// serialize is the shared serialization pipeline.
func serialize(encoder Encoder, registry *ConverterRegistry, v any) (serialization.SerializedData, error) {
	converter, err := registry.findSerializerConverter(v)
	if err != nil {
		return serialization.SerializedData{}, err
	}
	schema, err := converter.schema().CurrentSchema()
	if err != nil {
		return serialization.SerializedData{}, err
	}
	avroValue, err := converter.toSchema(v)
	if err != nil {
		return serialization.SerializedData{}, err
	}
	data, err := encoder.Marshal(schema, avroValue)
	if err != nil {
		return serialization.SerializedData{}, serialization.SerializerError{ID: fmt.Sprintf("%T", v), Cause: err}
	}
	return serialization.SerializedData{
		Data:                    data,
		Encoding:                encoder.Encoding(),
		Provider:                serialization.AVRO,
		SchemaType:              schemaTypeOf(schema),
		SchemaVersion:           converter.schema().CurrentVersion(),
		SchemaDefinition:        serialization.SchemaDefinition(schema.String()),
		SchemaCompatibilityMode: converter.schema().CompatibilityMode(),
	}, nil
}

// DeserializerProvider is a serialization.DeserializerProvider for Avro.
type DeserializerProvider struct {
	decoder  Decoder
	registry *ConverterRegistry
}

// NewDeserializerProvider builds an Avro deserializer provider from a decoder
// and a converter registry.
func NewDeserializerProvider(decoder Decoder, registry *ConverterRegistry) *DeserializerProvider {
	return &DeserializerProvider{decoder: decoder, registry: registry}
}

// Encoding returns the decoder's encoding.
func (p *DeserializerProvider) Encoding() serialization.Encoding { return p.decoder.Encoding() }

// Provider returns AVRO.
func (p *DeserializerProvider) Provider() serialization.Provider { return serialization.AVRO }

// Deserialize resolves the converter by the target type, picks the writer schema
// (definition > registered version > current), decodes into the Avro
// representation and projects back to the domain value. When the target is a
// pointer to an interface (polymorphic domain event), the concrete type is
// resolved from the schema type.
func (p *DeserializerProvider) Deserialize(_ context.Context, data serialization.SerializedData, target any) error {
	if isInterfaceTarget(target) {
		return deserializeInterface(p.decoder, p.registry, data, target)
	}
	return deserialize(p.decoder, p.registry, data, target)
}

// CollectionDeserializerProvider is a serialization.CollectionDeserializerProvider
// for Avro.
type CollectionDeserializerProvider struct {
	decoder  Decoder
	registry *ConverterRegistry
}

// NewCollectionDeserializerProvider builds an Avro collection deserializer
// provider.
func NewCollectionDeserializerProvider(decoder Decoder, registry *ConverterRegistry) *CollectionDeserializerProvider {
	return &CollectionDeserializerProvider{decoder: decoder, registry: registry}
}

// Encoding returns the decoder's encoding.
func (p *CollectionDeserializerProvider) Encoding() serialization.Encoding {
	return p.decoder.Encoding()
}

// Provider returns AVRO.
func (p *CollectionDeserializerProvider) Provider() serialization.Provider { return serialization.AVRO }

// DeserializeCollection deserializes a slice via its collection converter.
func (p *CollectionDeserializerProvider) DeserializeCollection(ctx context.Context, data serialization.SerializedData, target any) error {
	return deserialize(p.decoder, p.registry, data, target)
}

// deserialize is the shared deserialization pipeline.
func deserialize(decoder Decoder, registry *ConverterRegistry, data serialization.SerializedData, target any) error {
	if data.Encoding != decoder.Encoding() || data.Provider != serialization.AVRO {
		return serialization.DeserializerMismatchError{
			ExpectedEncoding: decoder.Encoding(),
			ExpectedProvider: serialization.AVRO,
			ActualEncoding:   data.Encoding,
			ActualProvider:   data.Provider,
		}
	}

	converter, err := registry.findDeserializerConverter(target)
	if err != nil {
		return err
	}
	writerSchema, err := writerSchema(converter, data)
	if err != nil {
		return err
	}
	return converter.deserialize(decoder, writerSchema, data.Data, target)
}

// writerSchema resolves the writer schema: schema definition in the data wins,
// then the registered schema version, then the current schema.
func writerSchema(converter erasedConverter, data serialization.SerializedData) (avro.Schema, error) {
	if data.SchemaDefinition != "" {
		return parseSchemaCached(string(data.SchemaDefinition))
	}
	if data.SchemaVersion != "" {
		return converter.schema().SchemaOf(data.SchemaVersion)
	}
	return converter.schema().CurrentSchema()
}

// schemaDefinitionCache caches parsed Avro schemas by their definition string.
// Without a schema registry the definition is embedded in every message, so
// parsing it once and reusing avoids re-parsing on each deserialization.
var schemaDefinitionCache sync.Map // string -> avro.Schema

// parseSchemaCached parses an Avro schema definition, reusing a cached parse.
func parseSchemaCached(definition string) (avro.Schema, error) {
	if v, ok := schemaDefinitionCache.Load(definition); ok {
		return v.(avro.Schema), nil
	}
	schema, err := avro.Parse(definition)
	if err != nil {
		return nil, err
	}
	schemaDefinitionCache.Store(definition, schema)
	return schema, nil
}

// isInterfaceTarget reports whether target is a pointer to an interface (e.g.
// *OrderEvent), which requires polymorphic deserialization.
func isInterfaceTarget(target any) bool {
	t := reflect.TypeOf(target)
	return t != nil && t.Kind() == reflect.Ptr && t.Elem().Kind() == reflect.Interface
}

// deserializeInterface deserializes a polymorphic value: it resolves the
// concrete converter by the schema type, decodes into the concrete value, and
// assigns it to the interface target.
func deserializeInterface(decoder Decoder, registry *ConverterRegistry, data serialization.SerializedData, target any) error {
	if data.Encoding != decoder.Encoding() || data.Provider != serialization.AVRO {
		return serialization.DeserializerMismatchError{
			ExpectedEncoding: decoder.Encoding(),
			ExpectedProvider: serialization.AVRO,
			ActualEncoding:   data.Encoding,
			ActualProvider:   data.Provider,
		}
	}
	converter, err := registry.findDeserializerConverterBySchemaType(data.SchemaType)
	if err != nil {
		return err
	}
	writerSchema, err := writerSchema(converter, data)
	if err != nil {
		return err
	}
	value, err := converter.deserializeValue(decoder, writerSchema, data.Data)
	if err != nil {
		return err
	}
	reflect.ValueOf(target).Elem().Set(reflect.ValueOf(value))
	return nil
}

// Compile-time interface compliance.
var (
	_ serialization.SerializerProvider             = (*SerializerProvider)(nil)
	_ serialization.CollectionSerializerProvider   = (*CollectionSerializerProvider)(nil)
	_ serialization.DeserializerProvider           = (*DeserializerProvider)(nil)
	_ serialization.CollectionDeserializerProvider = (*CollectionDeserializerProvider)(nil)
)
