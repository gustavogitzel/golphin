package avro

import (
	"fmt"

	"github.com/gustavogitzel/golphin/serialization"
)

// SchemaVersionNotFoundError occurs when a schema version is not registered.
type SchemaVersionNotFoundError struct {
	Version serialization.SchemaVersion
}

func (e SchemaVersionNotFoundError) Error() string {
	return fmt.Sprintf("schema version %q not found, data cannot be deserialized", e.Version)
}

// CompatibilityError occurs when schemas are incompatible under a given mode.
type CompatibilityError struct {
	Version serialization.SchemaVersion
	Details string
}

func (e CompatibilityError) Error() string {
	return fmt.Sprintf("schema is not compatible with version %q: %s", e.Version, e.Details)
}

// MissingSchemaError occurs when data cannot be deserialized without a schema
// type or schema definition.
type MissingSchemaError struct {
	Encoding serialization.Encoding
}

func (e MissingSchemaError) Error() string {
	return fmt.Sprintf("%s data cannot be deserialized without a schema type or schema definition", e.Encoding)
}
