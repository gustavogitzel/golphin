package autoconfigure

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/datadog"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/messaging"
	messaginglogging "github.com/gustavogitzel/golphin/messaging/logging"
	messagingmetrics "github.com/gustavogitzel/golphin/messaging/metrics"
	"github.com/gustavogitzel/golphin/messaging/schemaregistry"
	golphinsns "github.com/gustavogitzel/golphin/messaging/sns"
	golphinsqs "github.com/gustavogitzel/golphin/messaging/sqs"
	"github.com/gustavogitzel/golphin/metrics"
)

// awsNamedWiring holds the AWS wiring for a single named config: the SNS
// publisher client (publish), the SQS consumer client factory (consume), and
// their endpoint validators (when enabled).
type awsNamedWiring struct {
	snsClient       *sns.Client
	sqsClient       *sqs.Client
	consumerFactory *golphinsqs.SQSMessageConsumerClientFactory

	snsValidatorClient messaging.EndpointValidatorClient
	sqsValidatorClient messaging.EndpointValidatorClient

	logger logging.Logger
	meter  metrics.Meter
}

// AWSWiring builds AWS client adapters from named configs. Each name is built
// once; publishers/subscribers referencing the same name share the client.
// SNS is the publish backend, SQS the consume backend (SQS also supports
// publishing directly to a queue); there is no schema registry (that is a
// Kafka/Confluent concern).
type AWSWiring struct {
	wirings map[string]*awsNamedWiring
	logger  logging.Logger
	meter   metrics.Meter

	errorHandlerDecorators []func(*messaging.ErrorHandlerRegistryConfig)
}

// Compile-time interface compliance.
var _ Wiring = (*AWSWiring)(nil)

// NewAWSWiring builds the AWS wiring from named configs whose backend is "aws".
// The first declaration of a name wins (duplicates are ignored).
func NewAWSWiring(ctx context.Context, configs []config.NamedConfig, logger logging.Logger, meter metrics.Meter) (*AWSWiring, error) {
	w := &AWSWiring{wirings: map[string]*awsNamedWiring{}, logger: logger, meter: meter}
	for _, cfg := range configs {
		if cfg.Name == "" {
			return nil, fmt.Errorf("messaging autoconfigure: named config requires a name")
		}
		if _, ok := w.wirings[cfg.Name]; ok {
			continue
		}
		nw, err := buildAWSNamedWiring(ctx, cfg, logger, meter)
		if err != nil {
			return nil, err
		}
		w.wirings[cfg.Name] = nw
	}
	return w, nil
}

func buildAWSNamedWiring(ctx context.Context, cfg config.NamedConfig, logger logging.Logger, meter metrics.Meter) (*awsNamedWiring, error) {
	if cfg.AWS == nil {
		return nil, fmt.Errorf("messaging autoconfigure: config %q: backend %q is not aws", cfg.Name, cfg.Backend())
	}
	nw := &awsNamedWiring{logger: logger, meter: meter}
	if cfg.AWS.SNS != nil {
		client, err := newSNSClient(ctx, *cfg.AWS.SNS)
		if err != nil {
			return nil, fmt.Errorf("messaging autoconfigure: config %q: sns: %w", cfg.Name, err)
		}
		nw.snsClient = client
	}
	if cfg.AWS.SQS != nil {
		client, err := newSQSClient(ctx, *cfg.AWS.SQS)
		if err != nil {
			return nil, fmt.Errorf("messaging autoconfigure: config %q: sqs: %w", cfg.Name, err)
		}
		nw.sqsClient = client
		nw.consumerFactory = golphinsqs.NewSQSMessageConsumerClientFactory(client)
	}
	if cfg.EndpointValidation.Enabled {
		if err := nw.enableEndpointValidation(cfg.Name, cfg.EndpointValidation); err != nil {
			return nil, err
		}
	}
	return nw, nil
}

func (nw *awsNamedWiring) enableEndpointValidation(name string, cfg config.EndpointValidationConfig) error {
	ttl := defaultValidationCacheTTL
	if cfg.CacheTTL != "" {
		parsed, err := time.ParseDuration(cfg.CacheTTL)
		if err != nil {
			return fmt.Errorf("messaging autoconfigure: config %q: endpoint-validation cache-ttl: %w", name, err)
		}
		ttl = parsed
	}
	if nw.snsClient != nil {
		nw.snsValidatorClient = messaging.NewEndpointValidator(
			golphinsns.NewSnsEndpointValidatorClient(nw.snsClient),
			messaginglogging.LoggingEndpointValidatorMiddleware(nw.logger),
			messagingmetrics.CountingEndpointValidatorMiddleware(nw.meter),
			messagingmetrics.TimingEndpointValidatorMiddleware(nw.meter),
			messaging.CachedEndpointValidatorMiddleware(ttl),
		)
	}
	if nw.sqsClient != nil {
		nw.sqsValidatorClient = messaging.NewEndpointValidator(
			golphinsqs.NewSqsEndpointValidatorClient(nw.sqsClient),
			messaginglogging.LoggingEndpointValidatorMiddleware(nw.logger),
			messagingmetrics.CountingEndpointValidatorMiddleware(nw.meter),
			messagingmetrics.TimingEndpointValidatorMiddleware(nw.meter),
			messaging.CachedEndpointValidatorMiddleware(ttl),
		)
	}
	return nil
}

// newSNSClient builds an SNS client from config (region + endpoint override).
func newSNSClient(ctx context.Context, cfg config.SNSConfig) (*sns.Client, error) {
	opts := loadOptions(cfg.Region)
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, err
	}
	datadog.AppendAWSMiddleware(&awsCfg)
	return sns.NewFromConfig(awsCfg, func(o *sns.Options) {
		if cfg.EndpointOverride != "" {
			o.BaseEndpoint = aws.String(cfg.EndpointOverride)
		}
	}), nil
}

// newSQSClient builds an SQS client from config (region + endpoint override).
func newSQSClient(ctx context.Context, cfg config.SQSConfig) (*sqs.Client, error) {
	opts := loadOptions(cfg.Region)
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, err
	}
	datadog.AppendAWSMiddleware(&awsCfg)
	return sqs.NewFromConfig(awsCfg, func(o *sqs.Options) {
		if cfg.EndpointOverride != "" {
			o.BaseEndpoint = aws.String(cfg.EndpointOverride)
		}
	}), nil
}

// loadOptions builds the aws config.LoadOptions from a region (empty region
// relies on the default credential chain / env / profile).
func loadOptions(region string) []func(*awsconfig.LoadOptions) error {
	var opts []func(*awsconfig.LoadOptions) error
	if region != "" {
		opts = append(opts, awsconfig.WithRegion(region))
	}
	return opts
}

// Publisher builds an SNS message publisher for a named config (SQS publisher
// when only SQS is configured). The endpoint is the full SNS topic ARN (or SQS
// queue URL).
func (w *AWSWiring) Publisher(ctx context.Context, cfg config.PublisherConfig) (messaging.MessagePublisher, error) {
	nw, err := w.wiring(cfg.Config)
	if err != nil {
		return nil, err
	}
	switch {
	case nw.snsClient != nil:
		return buildPublisher(golphinsns.NewSNSMessagePublisherClient(nw.snsClient), nil, cfg, w.logger, w.meter)
	case nw.sqsClient != nil:
		return buildPublisher(golphinsqs.NewSQSMessagePublisherClient(nw.sqsClient), nil, cfg, w.logger, w.meter)
	default:
		return nil, fmt.Errorf("messaging autoconfigure: config %q: no sns or sqs backend configured", cfg.Config)
	}
}

// Subscriber builds an SQS message subscriber for a named config. The endpoint
// is the full SQS queue URL.
func (w *AWSWiring) Subscriber(configName string, cfg config.SubscriberConfig, handler messaging.MessageConsumerHandler) (messaging.MessageSubscriber, error) {
	factory, err := w.ConsumerClientFactory(configName)
	if err != nil {
		return nil, err
	}
	publisher := publisherBuilder(func(pc config.PublisherConfig) (messaging.MessagePublisher, error) {
		return w.Publisher(context.Background(), pc)
	})
	return buildSubscriber(factory, nil, configName, cfg, handler, w.logger, w.meter, w.errorHandlerDecorators, publisher)
}

// SchemaRegistry returns nil: AWS messaging has no schema registry.
func (w *AWSWiring) SchemaRegistry(string) (schemaregistry.SchemaRegistry, error) {
	return nil, nil
}

// ConsumerClientFactory returns the SQS consumer client factory for a named
// config.
func (w *AWSWiring) ConsumerClientFactory(configName string) (messaging.MessageConsumerClientFactory, error) {
	nw, err := w.wiring(configName)
	if err != nil {
		return nil, err
	}
	if nw.consumerFactory == nil {
		return nil, fmt.Errorf("messaging autoconfigure: config %q: no sqs backend configured", configName)
	}
	return nw.consumerFactory, nil
}

// Validate validates an endpoint against its backend: the SNS topic when SNS is
// configured, otherwise the SQS queue. It is a no-op when endpoint validation is
// disabled or no backend client is configured.
func (w *AWSWiring) Validate(ctx context.Context, configName string, endpoint messaging.Endpoint) error {
	nw, err := w.wiring(configName)
	if err != nil {
		return err
	}
	switch {
	case nw.snsValidatorClient != nil:
		return nw.snsValidatorClient.Validate(ctx, endpoint)
	case nw.sqsValidatorClient != nil:
		return nw.sqsValidatorClient.Validate(ctx, endpoint)
	default:
		return nil
	}
}

// WithErrorHandlers registers per-type message error handlers applied to every
// subscriber built by this wiring.
func (w *AWSWiring) WithErrorHandlers(decorators ...func(*messaging.ErrorHandlerRegistryConfig)) Wiring {
	w.errorHandlerDecorators = append(w.errorHandlerDecorators, decorators...)
	return w
}

// Close releases the endpoint validator clients (the AWS clients are stateless
// HTTP clients with nothing to close).
func (w *AWSWiring) Close() error {
	for _, nw := range w.wirings {
		if nw.snsValidatorClient != nil {
			_ = nw.snsValidatorClient.Close()
		}
		if nw.sqsValidatorClient != nil {
			_ = nw.sqsValidatorClient.Close()
		}
	}
	return nil
}

func (w *AWSWiring) wiring(configName string) (*awsNamedWiring, error) {
	nw, ok := w.wirings[configName]
	if !ok {
		return nil, fmt.Errorf("messaging autoconfigure: unknown named config %q", configName)
	}
	return nw, nil
}
