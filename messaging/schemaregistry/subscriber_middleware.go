package schemaregistry

import (
	"context"

	"github.com/gustavogitzel/golphin/messaging"
	bridge "github.com/gustavogitzel/golphin/messaging/serialization"
	"github.com/gustavogitzel/golphin/serialization"
)

// SchemaRegistrySubscriberMiddleware reads the schema registry id from the
// payload and reconstructs the serialization metadata (encoding, provider,
// schema type and definition) from the registry.
func SchemaRegistrySubscriberMiddleware(sr SchemaRegistry) messaging.MessageMiddleware {
	return func(next messaging.MessageFunc) messaging.MessageFunc {
		return func(ctx context.Context, endpoint messaging.Endpoint, msg messaging.Message) (messaging.Message, error) {
			if len(msg.Payload) < payloadHeaderSize || msg.Payload[0] != magicByte {
				return next(ctx, endpoint, msg)
			}
			schemaID, data := readSchemaID(msg.Payload)

			parsed, err := sr.GetParsedSchema(ctx, endpoint, schemaID)
			if err != nil {
				return messaging.Message{}, err
			}
			provider, ok := SchemaProviderByTypeName(parsed.TypeName())
			if !ok {
				return messaging.Message{}, UnsupportedSchemaProviderError{TypeName: parsed.TypeName()}
			}

			msg = bridge.SerializedMessage(
				msg.Ref,
				serialization.SerializedData{
					Data:             data,
					Encoding:         provider.Encoding(),
					Provider:         provider.Provider(),
					SchemaType:       parsed.SchemaType(),
					SchemaDefinition: parsed.SchemaDefinition(),
				},
				msg.Headers,
				msg.Timestamp,
			)
			return next(ctx, endpoint, msg)
		}
	}
}
