package schemastore

import (
	"context"
	"errors"

	"github.com/gustavogitzel/golphin/serialization"
)

// SchemaStoreDeserializerMiddleware hydrates the schema definition of a
// SerializedData from the store before deserialization, when the data lacks a
// definition but carries a schema type and version.
func SchemaStoreDeserializerMiddleware(store SchemaStore) serialization.DeserializerMiddleware {
	if store == nil {
		return func(next serialization.DeserializeFunc) serialization.DeserializeFunc { return next }
	}
	return func(next serialization.DeserializeFunc) serialization.DeserializeFunc {
		return func(ctx context.Context, data serialization.SerializedData, target any) error {
			if data.SchemaDefinition != "" || data.SchemaType == "" || data.SchemaVersion == "" {
				return next(ctx, data, target)
			}
			definition, err := store.Get(ctx, data.SchemaKey())
			if err != nil {
				var notFound SchemaNotFoundError
				if errors.As(err, &notFound) {
					return next(ctx, data, target)
				}
				return err
			}
			data.SchemaDefinition = definition
			return next(ctx, data, target)
		}
	}
}

// SchemaStoreCollectionDeserializerMiddleware is the collection variant of
// SchemaStoreDeserializerMiddleware.
func SchemaStoreCollectionDeserializerMiddleware(store SchemaStore) serialization.CollectionDeserializerMiddleware {
	if store == nil {
		return func(next serialization.CollectionDeserializeFunc) serialization.CollectionDeserializeFunc {
			return next
		}
	}
	return func(next serialization.CollectionDeserializeFunc) serialization.CollectionDeserializeFunc {
		return func(ctx context.Context, data serialization.SerializedData, target any) error {
			if data.SchemaDefinition != "" || data.SchemaType == "" || data.SchemaVersion == "" {
				return next(ctx, data, target)
			}
			definition, err := store.Get(ctx, data.SchemaKey())
			if err != nil {
				var notFound SchemaNotFoundError
				if errors.As(err, &notFound) {
					return next(ctx, data, target)
				}
				return err
			}
			data.SchemaDefinition = definition
			return next(ctx, data, target)
		}
	}
}
