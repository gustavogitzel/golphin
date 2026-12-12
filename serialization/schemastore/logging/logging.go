package logging

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
)

// LoggingRegisterMiddleware logs schema registration and its duration.
// It consumes the framework's logging.Logger facade.
func LoggingRegisterMiddleware(l logging.Logger) schemastore.RegisterMiddleware {
	return func(next schemastore.RegisterFunc) schemastore.RegisterFunc {
		return func(ctx context.Context, key serialization.SchemaKey, definition serialization.SchemaDefinition, mode serialization.SchemaCompatibilityMode) error {
			l.DebugContext(ctx, "registering schema", "schemaKey", key.String())

			start := time.Now()
			err := next(ctx, key, definition, mode)
			duration := time.Since(start)

			if err != nil {
				l.ErrorContext(ctx, "failed to register schema", "schemaKey", key.String(), "duration", duration, "error", err)
				return err
			}
			l.DebugContext(ctx, "schema registered", "schemaKey", key.String(), "duration", duration)
			return nil
		}
	}
}

// LoggingGetMiddleware logs schema retrieval and its duration.
// It consumes the framework's logging.Logger facade.
func LoggingGetMiddleware(l logging.Logger) schemastore.GetMiddleware {
	return func(next schemastore.GetFunc) schemastore.GetFunc {
		return func(ctx context.Context, key serialization.SchemaKey) (serialization.SchemaDefinition, error) {
			l.DebugContext(ctx, "getting schema", "schemaKey", key.String())

			start := time.Now()
			definition, err := next(ctx, key)
			duration := time.Since(start)

			if err != nil {
				l.ErrorContext(ctx, "failed to get schema", "schemaKey", key.String(), "duration", duration, "error", err)
				return definition, err
			}
			l.DebugContext(ctx, "schema retrieved", "schemaKey", key.String(), "duration", duration)
			return definition, nil
		}
	}
}
