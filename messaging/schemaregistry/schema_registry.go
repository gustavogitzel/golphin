// Package schemaregistry registers and resolves schemas against a Confluent
// schema registry, wiring the registry id into the message payload and
// reconstructing the serialization metadata on the subscriber side.
package schemaregistry

import (
	"context"

	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/serialization"
)

// SchemaRegistry registers and resolves schemas against a Confluent schema
// registry.
type SchemaRegistry interface {
	// GetSchemaID returns the id of the given schema definition, registering it
	// when auto-registration is enabled.
	GetSchemaID(
		ctx context.Context,
		endpoint messaging.Endpoint,
		definition serialization.SchemaDefinition,
		provider SchemaProvider,
		mode serialization.SchemaCompatibilityMode,
	) (int, error)

	// GetParsedSchema resolves a schema by its registry id for the given
	// endpoint.
	GetParsedSchema(ctx context.Context, endpoint messaging.Endpoint, schemaID int) (ParsedSchema, error)

	// Close releases the underlying schema registry client.
	Close() error
}

// ParsedSchema is a schema resolved from the registry, carrying the fields
// needed to reconstruct a SerializedData on the subscriber side.
type ParsedSchema struct {
	typeName         string
	schemaType       serialization.SchemaType
	schemaDefinition serialization.SchemaDefinition
}

// TypeName returns the schema registry type name (e.g. "AVRO").
func (p ParsedSchema) TypeName() string { return p.typeName }

// SchemaType returns the schema type (the Avro record full name).
func (p ParsedSchema) SchemaType() serialization.SchemaType { return p.schemaType }

// SchemaDefinition returns the canonical schema definition.
func (p ParsedSchema) SchemaDefinition() serialization.SchemaDefinition {
	return p.schemaDefinition
}
