package schemaregistry

import (
	"fmt"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/hamba/avro/v2"
)

// avroTypeName is the Confluent schema registry type name for Avro.
const avroTypeName = "AVRO"

// SchemaProvider identifies a schema format the registry can parse.
type SchemaProvider struct {
	typeName string
	provider serialization.Provider
	encoding serialization.Encoding
}

// avroSchemaProvider is the single supported provider (Avro / binary).
var avroSchemaProvider = SchemaProvider{
	typeName: avroTypeName,
	provider: serialization.AVRO,
	encoding: serialization.BINARY,
}

// AVRO returns the Avro schema provider.
func AVRO() SchemaProvider { return avroSchemaProvider }

// TypeName returns the schema registry type name of the provider.
func (p SchemaProvider) TypeName() string { return p.typeName }

// Provider returns the serialization provider.
func (p SchemaProvider) Provider() serialization.Provider { return p.provider }

// Encoding returns the serialization encoding.
func (p SchemaProvider) Encoding() serialization.Encoding { return p.encoding }

// Parse parses a schema definition into a ParsedSchema.
func (p SchemaProvider) Parse(definition serialization.SchemaDefinition) (ParsedSchema, error) {
	if p.typeName != avroTypeName {
		return ParsedSchema{}, fmt.Errorf("unsupported schema provider type %q", p.typeName)
	}
	return parseAvro(definition)
}

// SchemaProviderByTypeName returns the provider matching the given schema
// registry type name.
func SchemaProviderByTypeName(typeName string) (SchemaProvider, bool) {
	if typeName == avroTypeName {
		return avroSchemaProvider, true
	}
	return SchemaProvider{}, false
}

// SchemaProviderBy returns the provider matching the given serialization
// provider and encoding.
func SchemaProviderBy(provider serialization.Provider, encoding serialization.Encoding) (SchemaProvider, bool) {
	if provider == serialization.AVRO && encoding == serialization.BINARY {
		return avroSchemaProvider, true
	}
	return SchemaProvider{}, false
}

// parseAvro parses an Avro schema definition into a ParsedSchema.
func parseAvro(definition serialization.SchemaDefinition) (ParsedSchema, error) {
	schema, err := avro.Parse(string(definition))
	if err != nil {
		return ParsedSchema{}, err
	}
	return ParsedSchema{
		typeName:         avroTypeName,
		schemaType:       schemaTypeOf(schema),
		schemaDefinition: serialization.SchemaDefinition(schema.String()),
	}, nil
}

// schemaTypeOf derives the schema type from a parsed Avro schema, preferring
// the full name of named schemas and falling back to the primitive type.
func schemaTypeOf(schema avro.Schema) serialization.SchemaType {
	if named, ok := schema.(interface{ FullName() string }); ok {
		return serialization.SchemaType(named.FullName())
	}
	return serialization.SchemaType(string(schema.Type()))
}
