package schemastore

import (
	"context"

	"github.com/gustavogitzel/golphin/serialization"
)

// SchemaStore registers and retrieves serialization schemas.
type SchemaStore interface {
	Register(ctx context.Context, key serialization.SchemaKey, definition serialization.SchemaDefinition, mode serialization.SchemaCompatibilityMode) error
	Get(ctx context.Context, key serialization.SchemaKey) (serialization.SchemaDefinition, error)
}

// RegisterFunc is the execution function wrapped by RegisterMiddleware.
type RegisterFunc func(ctx context.Context, key serialization.SchemaKey, definition serialization.SchemaDefinition, mode serialization.SchemaCompatibilityMode) error

// RegisterMiddleware wraps schema registration. The first registered middleware
// is the outermost.
type RegisterMiddleware func(next RegisterFunc) RegisterFunc

// GetFunc is the execution function wrapped by GetMiddleware.
type GetFunc func(ctx context.Context, key serialization.SchemaKey) (serialization.SchemaDefinition, error)

// GetMiddleware wraps schema retrieval. The first registered middleware is the
// outermost.
type GetMiddleware func(next GetFunc) GetFunc
