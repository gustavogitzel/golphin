package schemastore

import (
	"context"

	"github.com/gustavogitzel/golphin/serialization"
)

// SchemaStoreSerializerMiddleware registers the schema produced by a
// serialization after it succeeds, when the data carries a full schema (type,
// version, definition and compatibility mode).
func SchemaStoreSerializerMiddleware(store SchemaStore) serialization.SerializerMiddleware {
	if store == nil {
		return func(next serialization.SerializeFunc) serialization.SerializeFunc { return next }
	}
	return func(next serialization.SerializeFunc) serialization.SerializeFunc {
		return func(ctx context.Context, v any) (serialization.SerializedData, error) {
			data, err := next(ctx, v)
			if err != nil {
				return data, err
			}
			if !hasFullSchema(data) {
				return data, nil
			}
			if err := store.Register(ctx, data.SchemaKey(), data.SchemaDefinition, data.SchemaCompatibilityMode); err != nil {
				return data, err
			}
			return data, nil
		}
	}
}

// SchemaStoreCollectionSerializerMiddleware is the collection variant of
// SchemaStoreSerializerMiddleware.
func SchemaStoreCollectionSerializerMiddleware(store SchemaStore) serialization.CollectionSerializerMiddleware {
	if store == nil {
		return func(next serialization.CollectionSerializeFunc) serialization.CollectionSerializeFunc { return next }
	}
	return func(next serialization.CollectionSerializeFunc) serialization.CollectionSerializeFunc {
		return func(ctx context.Context, values any) (serialization.SerializedData, error) {
			data, err := next(ctx, values)
			if err != nil {
				return data, err
			}
			if !hasFullSchema(data) {
				return data, nil
			}
			if err := store.Register(ctx, data.SchemaKey(), data.SchemaDefinition, data.SchemaCompatibilityMode); err != nil {
				return data, err
			}
			return data, nil
		}
	}
}

// hasFullSchema reports whether data carries every piece needed to register a
// schema: type, version, definition and compatibility mode.
func hasFullSchema(data serialization.SerializedData) bool {
	return data.SchemaType != "" &&
		data.SchemaVersion != "" &&
		data.SchemaDefinition != "" &&
		data.SchemaCompatibilityMode != ""
}
