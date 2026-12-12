package schemastore

import (
	"fmt"

	"github.com/gustavogitzel/golphin/serialization"
)

// SchemaNotFoundError indicates a schema is not registered.
type SchemaNotFoundError struct {
	ID      SchemaID
	Version serialization.SchemaVersion
}

func (e SchemaNotFoundError) Error() string {
	return fmt.Sprintf("schema with id %s and version %s not found", e.ID, e.Version)
}

// SchemaConflictError indicates a different schema was already registered for
// the same id+version (schema versions are immutable).
type SchemaConflictError struct {
	ID      SchemaID
	Version serialization.SchemaVersion
}

func (e SchemaConflictError) Error() string {
	return fmt.Sprintf("a different schema with id %s and version %s has already been registered, schema versions must be immutable", e.ID, e.Version)
}

// SchemaConcurrencyError indicates a concurrent write registered the same
// id+version while this registration was in flight.
type SchemaConcurrencyError struct {
	ID                         SchemaID
	Version                    serialization.SchemaVersion
	RegisteredSchemaDefinition serialization.SchemaDefinition
}

func (e SchemaConcurrencyError) Error() string {
	return fmt.Sprintf("concurrent modification error when registering schema with id %s and version %s", e.ID, e.Version)
}

// InvalidSchemaIDError indicates a schema id string is malformed.
type InvalidSchemaIDError struct {
	ID string
}

func (e InvalidSchemaIDError) Error() string {
	return fmt.Sprintf("invalid schema id: %q", e.ID)
}
