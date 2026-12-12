package schemaregistry

import (
	"context"

	"github.com/gustavogitzel/golphin/messaging"
	bridge "github.com/gustavogitzel/golphin/messaging/serialization"
)

// excludedHeaders are the schema metadata headers removed by the publisher
// decorator once the schema is registered (encoding, provider, definition and
// compatibility mode).
var excludedHeaders = []string{
	bridge.SchemaEncodingHeader,
	bridge.SchemaProviderHeader,
	bridge.SchemaDefinitionHeader,
	bridge.SchemaCompatibilityModeHeader,
}

// SchemaRegistryPublisherMiddleware registers the message schema and replaces
// the schema metadata headers with the schema registry id prefixed to the
// payload.
func SchemaRegistryPublisherMiddleware(sr SchemaRegistry) messaging.MessageMiddleware {
	return func(next messaging.MessageFunc) messaging.MessageFunc {
		return func(ctx context.Context, endpoint messaging.Endpoint, msg messaging.Message) (messaging.Message, error) {
			data, ok := bridge.SerializedDataOf(msg)
			if !ok {
				return next(ctx, endpoint, msg)
			}
			if data.SchemaDefinition == "" {
				return next(ctx, endpoint, msg)
			}
			provider, ok := SchemaProviderBy(data.Provider, data.Encoding)
			if !ok {
				return next(ctx, endpoint, msg)
			}
			schemaID, err := sr.GetSchemaID(ctx, endpoint, data.SchemaDefinition, provider, data.SchemaCompatibilityMode)
			if err != nil {
				return messaging.Message{}, err
			}
			msg.Headers = msg.Headers.WithoutAll(excludedHeaders...)
			msg.Payload = writeSchemaID(schemaID, msg.Payload)
			return next(ctx, endpoint, msg)
		}
	}
}
