package kafka

import (
	"errors"
	"fmt"
	"strings"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/datadog"
	"github.com/gustavogitzel/golphin/messaging"
)

// KafkaClientFactory creates Kafka admin, producer and consumer clients from a
// shared configuration.
type KafkaClientFactory interface {
	KafkaProperties() map[string]string
	CreateAdmin(node *ckafka.Node) (Admin, error)
	CreateProducer() (Producer, error)
	CreateConsumer(workerID messaging.WorkerID, batchSize int) (Consumer, error)
}

// KafkaClientFactoryOption configures a KafkaClientFactory.
type KafkaClientFactoryOption func(*KafkaClientFactoryConfig)

// KafkaClientFactoryConfig holds the raw configuration for a Kafka client
// factory.
type KafkaClientFactoryConfig struct {
	clientID         string
	groupID          string
	bootstrapServers []string
	properties       map[string]string
	middlewares      []KafkaClientFactoryMiddleware
}

// WithClientID sets the client id (required).
func WithClientID(clientID string) KafkaClientFactoryOption {
	return func(c *KafkaClientFactoryConfig) { c.clientID = clientID }
}

// WithGroupID sets the consumer group id (required to create consumers).
func WithGroupID(groupID string) KafkaClientFactoryOption {
	return func(c *KafkaClientFactoryConfig) { c.groupID = groupID }
}

// WithBootstrapServers sets the bootstrap servers (required, at least one).
func WithBootstrapServers(servers ...string) KafkaClientFactoryOption {
	return func(c *KafkaClientFactoryConfig) { c.bootstrapServers = append(c.bootstrapServers, servers...) }
}

// WithProperties merges the given Kafka properties.
func WithProperties(properties map[string]string) KafkaClientFactoryOption {
	return func(c *KafkaClientFactoryConfig) {
		for k, v := range properties {
			c.properties[k] = v
		}
	}
}

// WithFactoryMiddlewares appends client factory middlewares.
func WithFactoryMiddlewares(middlewares ...KafkaClientFactoryMiddleware) KafkaClientFactoryOption {
	return func(c *KafkaClientFactoryConfig) { c.middlewares = append(c.middlewares, middlewares...) }
}

// NewKafkaClientFactory builds a KafkaClientFactory.
func NewKafkaClientFactory(opts ...KafkaClientFactoryOption) (KafkaClientFactory, error) {
	cfg := KafkaClientFactoryConfig{properties: make(map[string]string)}
	for _, opt := range opts {
		opt(&cfg)
	}
	if len(cfg.bootstrapServers) == 0 {
		return nil, errors.New("bootstrap servers must be configured")
	}
	if cfg.clientID == "" {
		return nil, errors.New("client id must be configured")
	}
	return &kafkaClientFactory{
		clientID:         cfg.clientID,
		groupID:          cfg.groupID,
		bootstrapServers: cfg.bootstrapServers,
		properties:       cfg.properties,
		middlewares:      cfg.middlewares,
	}, nil
}

type kafkaClientFactory struct {
	clientID         string
	groupID          string
	bootstrapServers []string
	properties       map[string]string
	middlewares      []KafkaClientFactoryMiddleware
}

func (f *kafkaClientFactory) KafkaProperties() map[string]string { return f.properties }

func (f *kafkaClientFactory) CreateAdmin(node *ckafka.Node) (Admin, error) {
	customClientID := f.clientID
	bootstrap := strings.Join(f.bootstrapServers, ",")
	if node != nil {
		customClientID = fmt.Sprintf("%s-node-%d", f.clientID, node.ID)
		bootstrap = fmt.Sprintf("%s:%d", node.Host, node.Port)
	}

	props := ckafka.ConfigMap{
		"bootstrap.servers": bootstrap,
		"client.id":         customClientID,
	}
	for k, v := range f.properties {
		props[k] = v
	}
	return ckafka.NewAdminClient(&props)
}

func (f *kafkaClientFactory) CreateProducer() (Producer, error) {
	execution := CreateProducerFunc(func() (Producer, error) {
		props := ckafka.ConfigMap{
			"bootstrap.servers":                     strings.Join(f.bootstrapServers, ","),
			"acks":                                  "all",
			"enable.idempotence":                    "true",
			"max.in.flight.requests.per.connection": "1",
		}
		for k, v := range f.properties {
			props[k] = v
		}
		props["client.id"] = f.clientID

		raw, err := ckafka.NewProducer(&props)
		if err != nil {
			return nil, err
		}
		if datadog.Enabled() {
			return datadog.WrapProducer(raw), nil
		}
		return raw, nil
	})
	for i := len(f.middlewares) - 1; i >= 0; i-- {
		if f.middlewares[i].CreateProducer != nil {
			execution = f.middlewares[i].CreateProducer(execution)
		}
	}
	return execution()
}

func (f *kafkaClientFactory) CreateConsumer(workerID messaging.WorkerID, batchSize int) (Consumer, error) {
	execution := CreateConsumerFunc(func() (Consumer, error) {
		if f.groupID == "" {
			return nil, errors.New("group id is required to configure KafkaConsumer client")
		}
		props := ckafka.ConfigMap{
			"group.id":          f.groupID,
			"bootstrap.servers": strings.Join(f.bootstrapServers, ","),
			"max.poll.records":  batchSize,
			"auto.offset.reset": "earliest",
		}
		for k, v := range f.properties {
			props[k] = v
		}
		props["client.id"] = fmt.Sprintf("%s-%s", f.clientID, workerID)
		props["enable.auto.commit"] = "false"

		raw, err := ckafka.NewConsumer(&props)
		if err != nil {
			return nil, err
		}
		if datadog.Enabled() {
			return datadog.WrapConsumer(raw), nil
		}
		return raw, nil
	})
	for i := len(f.middlewares) - 1; i >= 0; i-- {
		if f.middlewares[i].CreateConsumer != nil {
			execution = f.middlewares[i].CreateConsumer(execution)
		}
	}
	return execution()
}
