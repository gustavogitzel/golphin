package autoconfigure

import (
	"fmt"
	"strings"
	"time"

	"github.com/gustavogitzel/golphin/backoff"
	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/messaging"
	messaginglogging "github.com/gustavogitzel/golphin/messaging/logging"
	messagingmetrics "github.com/gustavogitzel/golphin/messaging/metrics"
	"github.com/gustavogitzel/golphin/messaging/schemaregistry"
	messagingtracing "github.com/gustavogitzel/golphin/messaging/tracing"
	"github.com/gustavogitzel/golphin/metrics"
)

// buildPublisher assembles a messaging.MessagePublisher from an already-built
// publisher client. The strategy (direct/fan-out/router) and the
// default/excluded header middlewares are shared across every messaging backend
// (Kafka, SNS); only the client and the optional schema registry differ.
func buildPublisher(
	client messaging.MessagePublisherClient,
	schemaRegistry schemaregistry.SchemaRegistry,
	cfg config.PublisherConfig,
	logger logging.Logger,
	meter metrics.Meter,
) (messaging.MessagePublisher, error) {
	endpoints, err := resolvePublisherEndpoints(cfg)
	if err != nil {
		return nil, err
	}
	strategy, err := resolvePublisherStrategy(cfg, endpoints)
	if err != nil {
		return nil, err
	}
	id := messaging.MessagePublisherID(cfg.Config + "-" + strings.Join(endpoints, ","))
	var opts []messaging.PublisherOption
	opts = append(opts,
		messaging.WithPublisherMiddleware(messaginglogging.LoggingPublisherMiddleware(logger)),
		messaging.WithPublisherMiddleware(messagingmetrics.CountingPublisherMiddleware(meter)),
		messaging.WithPublisherMiddleware(messagingmetrics.TimingPublisherMiddleware(meter)),
	)
	if len(cfg.DefaultHeaders) > 0 {
		opts = append(opts, messaging.WithMessageMiddleware(messaging.WithDefaultHeaders(defaultMessageHeaders(cfg.DefaultHeaders)...)))
	}
	if len(cfg.ExcludedHeaders) > 0 {
		opts = append(opts, messaging.WithMessageMiddleware(messaging.WithExcludedHeaders(cfg.ExcludedHeaders...)))
	}
	if schemaRegistry != nil {
		opts = append(opts, messaging.WithMessageMiddleware(schemaregistry.SchemaRegistryPublisherMiddleware(schemaRegistry)))
	}
	// Trace propagation is the outermost message middleware: it injects the
	// W3C trace context before any other transform/serialize step.
	opts = append(opts, messaging.WithMessageMiddleware(messagingtracing.TracePropagationMessageMiddleware()))
	return messaging.NewPublisher(id, client, strategy, opts...)
}

// buildSubscriber assembles a messaging.MessageSubscriber from an already-built
// consumer client factory. The duration/int defaults, header middlewares,
// error-handler registry and logging/metrics subscriber middlewares are shared
// across every messaging backend; only the factory and the optional schema
// registry differ.
func buildSubscriber(
	factory messaging.MessageConsumerClientFactory,
	schemaRegistry schemaregistry.SchemaRegistry,
	configName string,
	cfg config.SubscriberConfig,
	handler messaging.MessageConsumerHandler,
	logger logging.Logger,
	meter metrics.Meter,
	errorHandlerDecorators []func(*messaging.ErrorHandlerRegistryConfig),
	publisher publisherBuilder,
) (messaging.MessageSubscriber, error) {
	var middlewares []messaging.MessageMiddleware
	if schemaRegistry != nil {
		middlewares = append(middlewares, schemaregistry.SchemaRegistrySubscriberMiddleware(schemaRegistry))
	}
	if len(cfg.DefaultHeaders) > 0 {
		middlewares = append(middlewares, messaging.WithDefaultHeaders(defaultMessageHeaders(cfg.DefaultHeaders)...))
	}
	if len(cfg.ExcludedHeaders) > 0 {
		middlewares = append(middlewares, messaging.WithExcludedHeaders(cfg.ExcludedHeaders...))
	}

	workers := cfg.Workers
	if workers == 0 {
		workers = defaultWorkers
	}
	pollTimeout, err := durationOr(cfg.PollTimeout, defaultPollTimeout)
	if err != nil {
		return nil, fmt.Errorf("messaging autoconfigure: subscriber %q: poll-timeout: %w", cfg.Endpoint, err)
	}
	pollSize := cfg.PollSize
	if pollSize == 0 {
		pollSize = defaultPollSize
	}
	bufferSize := cfg.BufferSize
	if bufferSize == 0 {
		bufferSize = defaultBufferSize
	}
	maxConcurrency := cfg.MaxConcurrency
	if maxConcurrency == 0 {
		maxConcurrency = defaultMaxConcurrency
	}
	commitInterval, err := durationOr(cfg.CommitInterval, defaultCommitInterval)
	if err != nil {
		return nil, fmt.Errorf("messaging autoconfigure: subscriber %q: commit-interval: %w", cfg.Endpoint, err)
	}

	var stopTimeout backoff.Backoff
	if cfg.StopTimeout != "" {
		d, err := time.ParseDuration(cfg.StopTimeout)
		if err != nil {
			return nil, fmt.Errorf("messaging autoconfigure: subscriber %q: stop-timeout: %w", cfg.Endpoint, err)
		}
		stopTimeout = backoff.Fixed(d)
	}
	var processTimeout backoff.Backoff
	if cfg.ProcessTimeout != "" {
		d, err := time.ParseDuration(cfg.ProcessTimeout)
		if err != nil {
			return nil, fmt.Errorf("messaging autoconfigure: subscriber %q: process-timeout: %w", cfg.Endpoint, err)
		}
		processTimeout = backoff.Fixed(d)
	}

	registryConfig, err := errorHandlerRegistryConfig(cfg.ErrorHandlers, publisher)
	if err != nil {
		return nil, fmt.Errorf("messaging autoconfigure: subscriber %q: error-handlers: %w", cfg.Endpoint, err)
	}
	for _, decorator := range errorHandlerDecorators {
		decorator(registryConfig)
	}
	errorHandlerRegistry := registryConfig.Build()

	return messaging.NewSubscriber(messaging.SubscriberConfig{
		ID:                   messaging.MessageSubscriberID(configName + "-" + cfg.Endpoint),
		Endpoint:             messaging.Endpoint(cfg.Endpoint),
		Workers:              workers,
		StopTimeout:          stopTimeout,
		ProcessTimeout:       processTimeout,
		PollTimeout:          backoff.Fixed(pollTimeout),
		PollSize:             pollSize,
		BufferSize:           bufferSize,
		MaxConcurrency:       maxConcurrency,
		CommitInterval:       backoff.Fixed(commitInterval),
		IgnoreOrdering:       cfg.IgnoreOrdering,
		Handler:              handler,
		ErrorHandlerRegistry: errorHandlerRegistry,
		ClientFactory:        factory,
		MessageMiddlewares:   middlewares,
		SubscriberMiddlewares: []messaging.SubscriberMiddleware{
			{Processing: messagingtracing.TracePropagationProcessing()},
			messaginglogging.LoggingSubscriberMiddleware(logger),
			messagingmetrics.CountingSubscriberMiddleware(meter),
			messagingmetrics.TimingSubscriberMiddleware(meter),
			messagingmetrics.GaugingSubscriberMiddleware(meter),
		},
	})
}
