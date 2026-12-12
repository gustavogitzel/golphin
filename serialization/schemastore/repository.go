package schemastore

import (
	"context"

	"github.com/gustavogitzel/golphin/serialization"
)

// SchemaRepository is the persistence port for schemas. Concrete backends
// (DynamoDB, S3, Scylla, R2DBC, …) implement it.
type SchemaRepository interface {
	// ValidateSchema validates the underlying schema storage (e.g. runs a
	// migration). It is invoked by the application on startup, not by the
	// store.
	ValidateSchema(ctx context.Context) error

	// ListVersions returns all registered versions of a schema id.
	ListVersions(ctx context.Context, id SchemaID) (map[serialization.SchemaVersion]serialization.SchemaDefinition, error)

	// Save registers a schema definition under id+version. It may return a
	// SchemaConcurrencyError when a concurrent write already registered the
	// same id+version.
	Save(ctx context.Context, id SchemaID, version serialization.SchemaVersion, definition serialization.SchemaDefinition) error

	// Get returns the schema definition for id+version. A missing schema is
	// represented by an empty definition and a nil error.
	Get(ctx context.Context, id SchemaID, version serialization.SchemaVersion) (serialization.SchemaDefinition, error)
}
