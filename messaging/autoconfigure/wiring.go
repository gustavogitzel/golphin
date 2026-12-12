package autoconfigure

import (
	"context"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/messaging/schemaregistry"
)

// Wiring abstracts the messaging transport: it exposes publishers, subscribers,
// consumer factories and schema registries by named config, so buses are built
// against this interface instead of a concrete broker (Kafka, SQS, ...).
type Wiring interface {
	// Publisher builds a message publisher from a publisher config (named config
	// plus endpoint, excluded/default headers).
	Publisher(ctx context.Context, cfg config.PublisherConfig) (messaging.MessagePublisher, error)
	// Subscriber builds a message subscriber for a named config.
	Subscriber(configName string, cfg config.SubscriberConfig, handler messaging.MessageConsumerHandler) (messaging.MessageSubscriber, error)
	// SchemaRegistry returns the schema registry for a named config, or nil.
	SchemaRegistry(configName string) (schemaregistry.SchemaRegistry, error)
	// ConsumerClientFactory returns the consumer client factory for a named
	// config.
	ConsumerClientFactory(configName string) (messaging.MessageConsumerClientFactory, error)
	// Validate validates an endpoint against the broker for a named config
	// (no-op when validation is disabled).
	Validate(ctx context.Context, configName string, endpoint messaging.Endpoint) error
	// WithErrorHandlers registers per-type message error handlers applied to
	// every subscriber built by this wiring.
	WithErrorHandlers(decorators ...func(*messaging.ErrorHandlerRegistryConfig)) Wiring
	// Close releases the broker-specific resources.
	Close() error
}
