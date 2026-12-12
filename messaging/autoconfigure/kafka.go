// Package autoconfigure is the golphin messaging auto-configuration: it wires the
// Kafka client factories from declarative named configs (`configs:`), instead of
// each bus/main instantiating client factories, validators, publishers and
// subscribers by hand.
// A named config is declared once and referenced by name (`config: kafka`) from
// publishers and subscribers across any bus. The wiring builds each client
// factory once and shares it, so buses never re-create the Kafka client.
package autoconfigure

import (
	"context"
	"fmt"
	"time"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/messaging/kafka"
	kafkalogging "github.com/gustavogitzel/golphin/messaging/kafka/logging"
	kafkametrics "github.com/gustavogitzel/golphin/messaging/kafka/metrics"
	messaginglogging "github.com/gustavogitzel/golphin/messaging/logging"
	messagingmetrics "github.com/gustavogitzel/golphin/messaging/metrics"
	"github.com/gustavogitzel/golphin/messaging/schemaregistry"
	"github.com/gustavogitzel/golphin/metrics"
)

// defaultValidationCacheTTL is the endpoint validation cache TTL when not
// configured.
const defaultValidationCacheTTL = time.Minute

// namedWiring holds the Kafka wiring for a single named config.
type namedWiring struct {
	clientFactory   kafka.KafkaClientFactory
	consumerFactory *kafka.KafkaMessageConsumerClientFactory
	validator       *messaging.EndpointValidator
	validatorClient *kafka.KafkaEndpointValidatorClient
	schemaRegistry  schemaregistry.SchemaRegistry
	logger          logging.Logger
	meter           metrics.Meter
}

// KafkaWiring builds Kafka client factories from named configs. Each name is
// built once; publishers/subscribers referencing the same name share the client
// factory.
type KafkaWiring struct {
	wirings map[string]*namedWiring
	logger  logging.Logger
	meter   metrics.Meter

	// errorHandlerDecorators mutate the per-subscriber error handler registry
	// before it is built, allowing the application to register per-type handlers
	// (Retry/Ignore/Publish) that the framework cannot know from config alone.
	errorHandlerDecorators []func(*messaging.ErrorHandlerRegistryConfig)
}

// Compile-time interface compliance.
var _ Wiring = (*KafkaWiring)(nil)

// NewKafkaWiring builds the Kafka wiring from named configs. The first
// declaration of a name wins (duplicates are ignored), so a config declared once
// is shared by every publisher/subscriber that references it. Logging and metrics
// are injected unconditionally (mandatory observability).
func NewKafkaWiring(configs []config.NamedConfig, logger logging.Logger, meter metrics.Meter) (*KafkaWiring, error) {
	w := &KafkaWiring{wirings: map[string]*namedWiring{}, logger: logger, meter: meter}
	for _, cfg := range configs {
		if cfg.Name == "" {
			return nil, fmt.Errorf("messaging autoconfigure: named config requires a name")
		}
		if _, ok := w.wirings[cfg.Name]; ok {
			continue
		}
		nw, err := buildNamedWiring(cfg, logger, meter)
		if err != nil {
			return nil, err
		}
		w.wirings[cfg.Name] = nw
	}
	return w, nil
}

// WithErrorHandlers registers decorators that mutate each subscriber's error
// handler registry before it is built. Use it to register per-type handlers
// (Retry/Ignore/Publish) from the application bootstrap, since the framework
// cannot resolve domain error types from config alone.
func (w *KafkaWiring) WithErrorHandlers(decorators ...func(*messaging.ErrorHandlerRegistryConfig)) Wiring {
	w.errorHandlerDecorators = append(w.errorHandlerDecorators, decorators...)
	return w
}

func buildNamedWiring(cfg config.NamedConfig, logger logging.Logger, meter metrics.Meter) (*namedWiring, error) {
	if cfg.Kafka == nil {
		return nil, fmt.Errorf("messaging autoconfigure: config %q: messaging backend %q not implemented (only kafka)", cfg.Name, cfg.Backend())
	}
	opts := []kafka.KafkaClientFactoryOption{
		kafka.WithBootstrapServers(cfg.Kafka.BootstrapServers...),
		kafka.WithClientID(cfg.Kafka.ClientID),
	}
	if cfg.Kafka.GroupID != "" {
		opts = append(opts, kafka.WithGroupID(cfg.Kafka.GroupID))
	}
	if len(cfg.Kafka.Properties) > 0 {
		opts = append(opts, kafka.WithProperties(cfg.Kafka.Properties))
	}

	clientFactory, err := kafka.NewKafkaClientFactory(opts...)
	if err != nil {
		return nil, fmt.Errorf("messaging autoconfigure: config %q: %w", cfg.Name, err)
	}

	nw := &namedWiring{
		clientFactory: clientFactory,
		consumerFactory: kafka.NewKafkaMessageConsumerClientFactory(clientFactory,
			kafkalogging.LoggingKafkaMessageConsumerClientMiddleware(logger),
			kafkametrics.CountingKafkaMessageConsumerClientMiddleware(meter),
			kafkametrics.GaugingKafkaMessageConsumerClientMiddleware(meter),
		),
		logger: logger,
		meter:  meter,
	}

	if cfg.EndpointValidation.Enabled {
		if err := nw.enableEndpointValidation(cfg.Name, cfg.EndpointValidation); err != nil {
			return nil, err
		}
	}
	if cfg.SchemaRegistry != nil {
		if err := nw.enableSchemaRegistry(cfg.Name, *cfg.SchemaRegistry); err != nil {
			return nil, err
		}
	}
	return nw, nil
}

func (nw *namedWiring) enableEndpointValidation(name string, cfg config.EndpointValidationConfig) error {
	validatorClient, err := kafka.NewKafkaEndpointValidatorClient(nw.clientFactory,
		kafkalogging.LoggingKafkaNodeValidatorMiddleware(nw.logger),
		kafkametrics.CountingKafkaNodeValidatorMiddleware(nw.meter),
		kafkametrics.TimingKafkaNodeValidatorMiddleware(nw.meter),
	)
	if err != nil {
		return fmt.Errorf("messaging autoconfigure: config %q: endpoint validator: %w", name, err)
	}
	ttl := defaultValidationCacheTTL
	if cfg.CacheTTL != "" {
		parsed, err := time.ParseDuration(cfg.CacheTTL)
		if err != nil {
			return fmt.Errorf("messaging autoconfigure: config %q: endpoint-validation cache-ttl: %w", name, err)
		}
		ttl = parsed
	}
	nw.validatorClient = validatorClient
	nw.validator = messaging.NewEndpointValidator(
		validatorClient,
		messaginglogging.LoggingEndpointValidatorMiddleware(nw.logger),
		messagingmetrics.CountingEndpointValidatorMiddleware(nw.meter),
		messagingmetrics.TimingEndpointValidatorMiddleware(nw.meter),
		messaging.CachedEndpointValidatorMiddleware(ttl),
	)
	return nil
}

// enableSchemaRegistry builds the Confluent schema registry from a named
// config's `schema-registry` block. The base URL and subject name strategy are
// required; the booleans default to false.
func (nw *namedWiring) enableSchemaRegistry(name string, cfg config.SchemaRegistryConfig) error {
	strategy, err := schemaregistry.ParseSubjectNameStrategy(cfg.Cached.SubjectNameStrategy)
	if err != nil {
		return fmt.Errorf("messaging autoconfigure: config %q: schema-registry: %w", name, err)
	}
	sr, err := schemaregistry.NewSchemaRegistry(
		schemaregistry.WithBaseURL(cfg.Cached.URL),
		schemaregistry.WithSubjectNameStrategy(strategy),
		schemaregistry.WithAutoRegisterSchemas(cfg.Cached.AutoRegisterSchemas),
		schemaregistry.WithNormalizeSchemas(cfg.Cached.NormalizeSchemas),
		schemaregistry.WithProperties(cfg.Cached.Properties),
	)
	if err != nil {
		return fmt.Errorf("messaging autoconfigure: config %q: schema-registry: %w", name, err)
	}
	nw.schemaRegistry = sr
	return nil
}

// Publisher builds a message publisher from a publisher config. The named config
// and endpoint come from cfg; the excluded/default headers are applied as
// message middlewares (defaults added only when absent, then exclusions removed).
func (w *KafkaWiring) Publisher(ctx context.Context, cfg config.PublisherConfig) (messaging.MessagePublisher, error) {
	nw, err := w.wiring(cfg.Config)
	if err != nil {
		return nil, err
	}
	client, err := kafka.NewKafkaMessagePublisherClient(nw.clientFactory)
	if err != nil {
		return nil, err
	}
	return buildPublisher(client, nw.schemaRegistry, cfg, w.logger, w.meter)
}

// resolvePublisherEndpoints returns the publisher target topics. The plural
// `endpoints` takes precedence over the singular `endpoint`; at least one
// endpoint must resolve or an error is returned.
func resolvePublisherEndpoints(cfg config.PublisherConfig) ([]string, error) {
	if len(cfg.Endpoints) > 0 {
		return cfg.Endpoints, nil
	}
	if cfg.Endpoint == "" {
		return nil, fmt.Errorf("messaging autoconfigure: publisher %q: at least one endpoint must be defined", cfg.Config)
	}
	return []string{cfg.Endpoint}, nil
}

// resolvePublisherStrategy maps the publisher `type` (defaulting to "direct") to
// a messaging.PublisherStrategy over the resolved endpoints.
func resolvePublisherStrategy(cfg config.PublisherConfig, endpoints []string) (messaging.PublisherStrategy, error) {
	kind := cfg.Type
	if kind == "" {
		kind = "direct"
	}
	converted := make([]messaging.Endpoint, 0, len(endpoints))
	for _, e := range endpoints {
		converted = append(converted, messaging.Endpoint(e))
	}
	switch kind {
	case "direct":
		if len(converted) != 1 {
			return messaging.PublisherStrategy{}, fmt.Errorf("messaging autoconfigure: publisher %q: type %q requires exactly one endpoint, got %d", cfg.Config, kind, len(converted))
		}
		return messaging.Direct(converted[0]), nil
	case "fan-out":
		return messaging.FanOut(converted...), nil
	case "router":
		return messaging.Router(converted...), nil
	default:
		return messaging.PublisherStrategy{}, fmt.Errorf("messaging autoconfigure: publisher %q: unknown type %q (expected direct, fan-out or router)", cfg.Config, kind)
	}
}

// defaultMessageHeaders converts the config default headers into messaging
// headers.
func defaultMessageHeaders(headers []config.DefaultHeaderConfig) []messaging.MessageHeader {
	out := make([]messaging.MessageHeader, 0, len(headers))
	for _, h := range headers {
		out = append(out, messaging.MessageHeader{Name: h.Name, Value: h.Value})
	}
	return out
}

// SchemaRegistry returns the schema registry for a named config, or nil when
// the config has no `schema-registry` block.
func (w *KafkaWiring) SchemaRegistry(configName string) (schemaregistry.SchemaRegistry, error) {
	nw, err := w.wiring(configName)
	if err != nil {
		return nil, err
	}
	return nw.schemaRegistry, nil
}

// ConsumerClientFactory returns the consumer client factory for a named
// config.
func (w *KafkaWiring) ConsumerClientFactory(configName string) (messaging.MessageConsumerClientFactory, error) {
	nw, err := w.wiring(configName)
	if err != nil {
		return nil, err
	}
	return nw.consumerFactory, nil
}

// subscriber defaults (mirror the previous hardcoded newSubscriber).
const (
	defaultWorkers        = 1
	defaultPollTimeout    = time.Second
	defaultPollSize       = 10
	defaultBufferSize     = 10
	defaultMaxConcurrency = 1
	defaultCommitInterval = time.Second
)

// Subscriber builds a Kafka message subscriber from a named config, a subscriber
// config and a handler. Durations and ints fall back to defaults when zero.
func (w *KafkaWiring) Subscriber(configName string, cfg config.SubscriberConfig, handler messaging.MessageConsumerHandler) (messaging.MessageSubscriber, error) {
	factory, err := w.ConsumerClientFactory(configName)
	if err != nil {
		return nil, err
	}
	sr, err := w.SchemaRegistry(configName)
	if err != nil {
		return nil, err
	}
	publisher := publisherBuilder(func(pc config.PublisherConfig) (messaging.MessagePublisher, error) {
		return w.Publisher(context.Background(), pc)
	})
	return buildSubscriber(factory, sr, configName, cfg, handler, w.logger, w.meter, w.errorHandlerDecorators, publisher)
}

func durationOr(value string, def time.Duration) (time.Duration, error) {
	if value == "" {
		return def, nil
	}
	return time.ParseDuration(value)
}

// Validate validates an endpoint against the broker for a named config (no-op
// when validation is disabled).
func (w *KafkaWiring) Validate(ctx context.Context, configName string, endpoint messaging.Endpoint) error {
	nw, err := w.wiring(configName)
	if err != nil {
		return err
	}
	if nw.validator == nil {
		return nil
	}
	return nw.validator.Validate(ctx, endpoint)
}

// Close closes every endpoint-validator admin client and schema registry.
func (w *KafkaWiring) Close() error {
	for _, nw := range w.wirings {
		if nw.validatorClient != nil {
			if err := nw.validatorClient.Close(); err != nil {
				return err
			}
		}
		if nw.schemaRegistry != nil {
			if err := nw.schemaRegistry.Close(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *KafkaWiring) wiring(configName string) (*namedWiring, error) {
	nw, ok := w.wirings[configName]
	if !ok {
		return nil, fmt.Errorf("messaging autoconfigure: config %q not found", configName)
	}
	return nw, nil
}
