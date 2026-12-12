// Package config defines the declarative, YAML-backed configuration consumed by
// the golphin auto-configuration. The framework reads infrastructure wiring from
// here instead of each main instantiating clients, validators, publishers and
// endpoints by hand.
// Each bus carries a `messaging`
// section with a `configs` list (named messaging configs, the infrastructure) and
// `publishers`/`subscribers` that reference a config by name (`config: kafka`).
// The messaging auto-configuration owns the named configs; buses correlate by
// name and never re-create the Kafka client.
// The structs hold only infrastructure concerns. Domain types (aggregate ids,
// events, serializers) are still registered by the application, because Go has
// no dependency-injection reflection.
package config

import (
	"bytes"
	"fmt"
	"os"

	"github.com/gustavogitzel/golphin/serialization"
	"gopkg.in/yaml.v3"
)

// Config is the root configuration file. It holds the `golphin:` block (the Go
type Config struct {
	// Golphin is the framework configuration.
	Golphin GolphinConfig `yaml:"golphin"`
}

// GolphinConfig is the `golphin:` block: store endpoints plus the bus messaging
// sections.
type GolphinConfig struct {
	// Strict enables strict configuration validation at load time: missing
	// required fields (Kafka bootstrap servers, publisher/subscriber endpoints,
	// ...) fail fast instead of surfacing later at client construction. Lenient
	// (default) tolerates them, applying defaults where sensible.
	Strict bool `yaml:"strict"`
	// EventStore configures the event store endpoints.
	EventStore EventStoreConfig `yaml:"event-store"`
	// SnapshotStore configures the snapshot store endpoints.
	SnapshotStore SnapshotStoreConfig `yaml:"snapshot-store"`
	// CommandBus configures the command bus messaging.
	CommandBus BusConfig `yaml:"command-bus"`
	// EventBus configures the event bus messaging.
	EventBus BusConfig `yaml:"event-bus"`
	// EventStreamBus configures the event stream bus messaging.
	EventStreamBus BusConfig `yaml:"event-stream-bus"`
	// SnapshotBus configures the snapshot bus messaging.
	SnapshotBus BusConfig `yaml:"snapshot-bus"`
	// QueryBus configures the query bus (in-memory dispatchers).
	QueryBus QueryBusConfig `yaml:"query-bus"`
	// Snapshotter configures the snapshotter (thresholds + endpoints).
	Snapshotter SnapshotterConfig `yaml:"snapshotter"`
	// EventRelay configures the event relay (outbox pattern for events).
	EventRelay EventRelayConfig `yaml:"event-relay"`
	// SnapshotRelay configures the snapshot relay (outbox pattern for snapshots).
	SnapshotRelay SnapshotRelayConfig `yaml:"snapshot-relay"`
	// Postgres configures the shared PostgreSQL datasource (used by the schema
	// store and any store whose persistence backend is r2dbc.postgresql).
	Postgres PostgresConfig `yaml:"postgres"`
	// Mutex configures the distributed mutex used to serialize command handler
	// execution (optional; when unset, no mutex is built).
	Mutex MutexConfig `yaml:"mutex"`
}

// MutexConfig configures the distributed mutex. mutex` block.
type MutexConfig struct {
	// Client selects the mutex backend ("redis"). Empty disables the mutex.
	Client string `yaml:"client"`
	// Redis configures the Redis (RedLock) backend.
	Redis RedisMutexConfig `yaml:"redis"`
}

// RedisMutexConfig configures the Redis (RedLock) mutex backend.
type RedisMutexConfig struct {
	// ConsistencyLevel is "all" or "quorum".
	ConsistencyLevel string `yaml:"consistency-level"`
	// ServicePrefix is the RedLock key service prefix.
	ServicePrefix string `yaml:"service-prefix"`
	// CommandTimeout is the per-command timeout (duration).
	CommandTimeout string `yaml:"command-timeout"`
	// SocketTimeout is the dial/read timeout (duration).
	SocketTimeout string `yaml:"socket-timeout"`
	// Addresses lists the Redis node addresses ("host:port"), one connection per
	// address.
	Addresses []string `yaml:"addresses"`
}

// PostgresConfig configures the shared PostgreSQL datasource.
type PostgresConfig struct {
	// URL is the PostgreSQL connection URL (e.g.
	// postgres://user:pass@host:5432/db?sslmode=disable).
	URL string `yaml:"url"`
}

// SchemaStoreConfig configures the serialization schema store. At most one
// backend must be set.
type SchemaStoreConfig struct {
	// ValidateSchemaOnInit validates the schema store schema at startup.
	ValidateSchemaOnInit bool `yaml:"validate-schema-on-init"`
	// R2dbc configures the R2DBC (PostgreSQL) schema store backend.
	R2dbc *R2dbcSchemaStoreConfig `yaml:"r2dbc"`
	// Scylla configures the Scylla/Cassandra schema store backend.
	Scylla *ScyllaSchemaStoreConfig `yaml:"scylla"`
	// AWS configures the AWS schema store backend (S3 or DynamoDB).
	AWS *AWSSchemaStoreConfig `yaml:"aws"`
}

// Backend returns the name of the configured schema store backend ("r2dbc",
// "scylla", "s3" or "dynamo"), or "" when none is set.
func (s SchemaStoreConfig) Backend() string {
	switch {
	case s.R2dbc != nil:
		return "r2dbc"
	case s.Scylla != nil:
		return "scylla"
	case s.AWS != nil && s.AWS.S3 != nil:
		return "s3"
	case s.AWS != nil && s.AWS.Dynamo != nil:
		return "dynamo"
	default:
		return ""
	}
}

// R2dbcSchemaStoreConfig configures the R2DBC schema store backend.
type R2dbcSchemaStoreConfig struct {
	// Postgresql configures the PostgreSQL schema store backend.
	Postgresql PostgresqlSchemaStoreConfig `yaml:"postgresql"`
}

// PostgresqlSchemaStoreConfig configures the PostgreSQL schema store backend.
type PostgresqlSchemaStoreConfig struct {
	// TableName is the table backing the schema store.
	TableName string `yaml:"table-name"`
}

// ScyllaSchemaStoreConfig configures the Scylla schema store backend.
type ScyllaSchemaStoreConfig struct {
	// Hosts lists the Scylla/Cassandra contact points.
	Hosts []string `yaml:"hosts"`
	// TableName is the table backing the schema store.
	TableName string `yaml:"table-name"`
	// KeyspaceName is the Scylla keyspace.
	KeyspaceName string `yaml:"keyspace-name"`
}

// AWSSchemaStoreConfig configures the AWS schema store backend (S3 or DynamoDB).
type AWSSchemaStoreConfig struct {
	// S3 configures the S3 backend.
	S3 *S3SchemaStoreConfig `yaml:"s3"`
	// Dynamo configures the DynamoDB backend.
	Dynamo *DynamoSchemaStoreConfig `yaml:"dynamo"`
}

// S3SchemaStoreConfig configures the S3 schema store backend.
type S3SchemaStoreConfig struct {
	BucketName       string          `yaml:"bucket-name"`
	KeyPrefix        string          `yaml:"key-prefix"`
	Region           string          `yaml:"region"`
	EndpointOverride string          `yaml:"endpoint-override"`
	MetricsNamespace string          `yaml:"metrics-namespace"`
	NettyNio         *NettyNioConfig `yaml:"netty-nio"`
}

// DynamoSchemaStoreConfig configures the DynamoDB schema store backend.
type DynamoSchemaStoreConfig struct {
	TableName        string          `yaml:"table-name"`
	ServicePrefix    string          `yaml:"service-prefix"`
	Region           string          `yaml:"region"`
	EndpointOverride string          `yaml:"endpoint-override"`
	MetricsNamespace string          `yaml:"metrics-namespace"`
	NettyNio         *NettyNioConfig `yaml:"netty-nio"`
}

// EventStoreConfig configures the event store.
type EventStoreConfig struct {
	// Registry lists the event store registries (persistence wiring).
	Registry []StoreRegistryConfig `yaml:"registry"`
	// Endpoints lists the HTTP endpoints to expose (event stream reads).
	Endpoints []StoreEndpointConfig `yaml:"endpoints"`
}

// SnapshotStoreConfig configures the snapshot store.
type SnapshotStoreConfig struct {
	// Registry lists the snapshot store registries (persistence wiring).
	Registry []StoreRegistryConfig `yaml:"registry"`
	// Endpoints lists the HTTP endpoints to expose (snapshot reads).
	Endpoints []StoreEndpointConfig `yaml:"endpoints"`
}

// StoreRegistryConfig configures a store registry (the persistence side of the
// event store or snapshot store).
type StoreRegistryConfig struct {
	// ID identifies the store (e.g. "primary").
	ID string `yaml:"id"`
	// AggregateTypes lists the aggregate types served by this store.
	AggregateTypes []string `yaml:"aggregate-types"`
	// AccessControl configures the store access control (read/write policies).
	AccessControl AccessControlConfig `yaml:"access-control"`
	// Serialization selects the persistence encoding and provider.
	Serialization SerializationConfig `yaml:"serialization"`
	// Persistence configures the persistence backend.
	Persistence PersistenceConfig `yaml:"persistence"`
}

// PersistenceConfig configures a store persistence backend. Exactly one backend
// must be set (r2dbc, scylla or aws).
type PersistenceConfig struct {
	// ValidateSchemaOnInit validates the persistence schema at startup.
	ValidateSchemaOnInit bool `yaml:"validate-schema-on-init"`
	// Mode selects the snapshot persistence mode ("all-versions" or
	// "latest-version"); used only by the snapshot store.
	Mode string `yaml:"mode"`
	// R2dbc configures the R2DBC (PostgreSQL) backend.
	R2dbc *R2dbcPersistenceConfig `yaml:"r2dbc"`
	// Scylla configures the Scylla/Cassandra backend.
	Scylla *ScyllaPersistenceConfig `yaml:"scylla"`
	// AWS configures the AWS backend (S3 or DynamoDB).
	AWS *AWSPersistenceConfig `yaml:"aws"`
	// InMemory configures the in-memory backend.
	InMemory *InMemoryPersistenceConfig `yaml:"in-memory"`
}

// Backend returns the name of the configured persistence backend ("r2dbc",
// "scylla", "s3", "dynamo" or "in-memory"), or "" when none is set.
func (p PersistenceConfig) Backend() string {
	switch {
	case p.R2dbc != nil:
		return "r2dbc"
	case p.Scylla != nil:
		return "scylla"
	case p.AWS != nil && p.AWS.S3 != nil:
		return "s3"
	case p.AWS != nil && p.AWS.Dynamo != nil:
		return "dynamo"
	case p.InMemory != nil:
		return "in-memory"
	default:
		return ""
	}
}

// R2dbcPersistenceConfig configures the R2DBC persistence backend.
type R2dbcPersistenceConfig struct {
	// Postgresql configures the PostgreSQL backend.
	Postgresql PostgresqlPersistenceConfig `yaml:"postgresql"`
}

// PostgresqlPersistenceConfig configures the PostgreSQL backend.
type PostgresqlPersistenceConfig struct {
	// TableName is the table backing the store.
	TableName string `yaml:"table-name"`
}

// ScyllaPersistenceConfig configures the Scylla/Cassandra backend.
type ScyllaPersistenceConfig struct {
	// Hosts lists the Scylla/Cassandra contact points.
	Hosts []string `yaml:"hosts"`
	// TableName is the table backing the store.
	TableName string `yaml:"table-name"`
	// KeyspaceName is the Scylla keyspace.
	KeyspaceName string `yaml:"keyspace-name"`
	// TTL is the row TTL.
	TTL string `yaml:"ttl"`
}

// AWSPersistenceConfig configures the AWS backend (S3 or DynamoDB).
type AWSPersistenceConfig struct {
	// S3 configures the S3 backend.
	S3 *S3PersistenceConfig `yaml:"s3"`
	// Dynamo configures the DynamoDB backend.
	Dynamo *DynamoPersistenceConfig `yaml:"dynamo"`
}

// S3PersistenceConfig configures the S3 backend.
type S3PersistenceConfig struct {
	Region           string          `yaml:"region"`
	BucketName       string          `yaml:"bucket-name"`
	KeyPrefix        string          `yaml:"key-prefix"`
	EndpointOverride string          `yaml:"endpoint-override"`
	MetricsNamespace string          `yaml:"metrics-namespace"`
	NettyNio         *NettyNioConfig `yaml:"netty-nio"`
}

// DynamoPersistenceConfig configures the DynamoDB backend.
type DynamoPersistenceConfig struct {
	TableName        string          `yaml:"table-name"`
	ServicePrefix    string          `yaml:"service-prefix"`
	TTL              string          `yaml:"ttl"`
	Region           string          `yaml:"region"`
	EndpointOverride string          `yaml:"endpoint-override"`
	MetricsNamespace string          `yaml:"metrics-namespace"`
	NettyNio         *NettyNioConfig `yaml:"netty-nio"`
}

// InMemoryPersistenceConfig configures the in-memory backend.
type InMemoryPersistenceConfig struct {
	ExpireAfterAccess string `yaml:"expire-after-access"`
	ExpireAfterWrite  string `yaml:"expire-after-write"`
	InitialCapacity   int    `yaml:"initial-capacity"`
	MaximumSize       int64  `yaml:"maximum-size"`
	RecordStats       bool   `yaml:"record-stats"`
	// VictimStoreID is accepted for SnapshotStore compatibility: when the
	// snapshot store is not cached, the in-memory layer is bypassed.
	VictimStoreID string `yaml:"victim-store-id"`
}

// StoreEndpointConfig configures a single store HTTP endpoint.
type StoreEndpointConfig struct {
	// BasePath is the URL prefix (e.g. "/orders").
	BasePath string `yaml:"base-path"`
	// AggregateType is the aggregate type name (e.g. "order").
	AggregateType string `yaml:"aggregate-type"`
	// Serialization selects the encoding and provider for the endpoint output.
	Serialization SerializationConfig `yaml:"serialization"`
}

// BusConfig configures a bus (command, event, event stream or snapshot) and its
// messaging.
type BusConfig struct {
	// Enabled enables the bus (default: false).
	Enabled bool `yaml:"enabled"`
	// InMemory configures the in-memory (in-process) dispatchers.
	InMemory InMemoryConfig `yaml:"in-memory"`
	// Messaging configures the bus messaging (named configs + publishers +
	// subscribers).
	Messaging MessagingConfig `yaml:"messaging"`
}

// InMemoryConfig configures the in-memory (in-process) dispatchers of a bus.
type InMemoryConfig struct {
	// Dispatchers lists the in-memory dispatchers, each routing a set of
	// command/event/aggregate types locally.
	Dispatchers []InMemoryDispatcherConfig `yaml:"dispatchers"`
}

// InMemoryDispatcherConfig configures a single in-memory dispatcher.
type InMemoryDispatcherConfig struct {
	// AggregateTypes lists the aggregate types handled in-memory.
	AggregateTypes []string `yaml:"aggregate-types"`
	// CommandTypes lists the concrete command types handled in-memory, by their
	// reflect name (e.g. "order.PayOrderCommand").
	CommandTypes []string `yaml:"command-types"`
	// EventTypes lists the concrete event types handled in-memory, by their
	// reflect name (e.g. "order.OrderPaid").
	EventTypes []string `yaml:"event-types"`
}

// MessagingConfig configures a bus messaging section. It declares the named
// configs (infrastructure, owned by the messaging auto-configuration) and the
// publishers/subscribers that reference them by name.
type MessagingConfig struct {
	// Configs lists the named messaging configs (e.g. a "kafka" config).
	Configs []NamedConfig `yaml:"configs"`
	// Publishers lists the publishers to pre-build, each referencing a config.
	Publishers []PublisherConfig `yaml:"publishers"`
	// Subscribers lists the subscribers to pre-build, each referencing a config.
	Subscribers []SubscriberConfig `yaml:"subscribers"`
}

// NamedConfig is a named messaging config: a name plus a messaging backend
// (kafka or aws) and optional endpoint validation. It is the infrastructure unit
// referenced by publishers/subscribers via their `config` field.
type NamedConfig struct {
	// Name is the config name referenced by `config: <name>`.
	Name string `yaml:"name"`
	// Kafka configures the Kafka backend.
	Kafka *KafkaConfig `yaml:"kafka"`
	// AWS configures the AWS backend (SNS or SQS).
	AWS *AWSMessagingConfig `yaml:"aws"`
	// EndpointValidation configures pre-use endpoint (topic) validation.
	EndpointValidation EndpointValidationConfig `yaml:"endpoint-validation"`
	// SchemaRegistry configures the Confluent schema registry used to register
	// and resolve Avro schemas (optional). When nil, schemas are embedded in
	// each message.
	SchemaRegistry *SchemaRegistryConfig `yaml:"schema-registry"`
}

// Backend returns the name of the configured messaging backend ("kafka" or
// "aws"), or "" when none is set.
func (c NamedConfig) Backend() string {
	switch {
	case c.Kafka != nil:
		return "kafka"
	case c.AWS != nil:
		return "aws"
	default:
		return ""
	}
}

// AWSMessagingConfig configures the AWS messaging backend (SNS or SQS).
type AWSMessagingConfig struct {
	// SNS configures the SNS (publish) backend.
	SNS *SNSConfig `yaml:"sns"`
	// SQS configures the SQS (consume) backend.
	SQS *SQSConfig `yaml:"sqs"`
}

// SNSConfig configures an SNS publish backend.
type SNSConfig struct {
	Account          string          `yaml:"account"`
	Region           string          `yaml:"region"`
	EndpointOverride string          `yaml:"endpoint-override"`
	MetricsNamespace string          `yaml:"metrics-namespace"`
	NettyNio         *NettyNioConfig `yaml:"netty-nio"`
}

// SQSConfig configures an SQS consume backend.
type SQSConfig struct {
	Account           string          `yaml:"account"`
	Region            string          `yaml:"region"`
	EndpointOverride  string          `yaml:"endpoint-override"`
	MetricsNamespace  string          `yaml:"metrics-namespace"`
	NettyNio          *NettyNioConfig `yaml:"netty-nio"`
	VisibilityTimeout string          `yaml:"visibility-timeout"`
}

// KafkaConfig configures a Kafka client.
type KafkaConfig struct {
	// BootstrapServers lists the Kafka bootstrap servers (at least one).
	BootstrapServers []string `yaml:"bootstrap-servers"`
	// ClientID identifies this client (required).
	ClientID string `yaml:"client-id"`
	// GroupID is the consumer group id (required to consume).
	GroupID string `yaml:"group-id"`
	// NodeValidation configures pre-use node (broker) validation.
	NodeValidation ValidationConfig `yaml:"node-validation"`
	// Properties are extra raw Kafka properties merged into every client.
	Properties map[string]string `yaml:"properties"`
}

// EndpointValidationConfig configures pre-use endpoint validation.
type EndpointValidationConfig struct {
	// Enabled enables endpoint validation (default: false).
	Enabled bool `yaml:"enabled"`
	// CacheTTL is the successful-validation cache TTL (default: 1m).
	CacheTTL string `yaml:"cache-ttl"`
	// CacheJitter is the cache TTL jitter factor (0..1).
	CacheJitter float64 `yaml:"cache-jitter"`
}

// SchemaRegistryConfig configures the Confluent schema registry for a named
// messaging config. cached` block.
type SchemaRegistryConfig struct {
	// Cached configures the (cached) schema registry client.
	Cached CachedSchemaRegistryConfig `yaml:"cached"`
}

// CachedSchemaRegistryConfig configures the schema registry client.
type CachedSchemaRegistryConfig struct {
	// URL is the schema registry base URL (required).
	URL string `yaml:"url"`
	// Capacity is accepted for config compatibility but unused: the golphin
	// registry client (Confluent) manages its own lookup cache.
	Capacity int `yaml:"capacity"`
	// SubjectNameStrategy selects the subject naming strategy (required):
	// ENDPOINT_NAME, SCHEMA_NAME or ENDPOINT_SCHEMA_NAME.
	SubjectNameStrategy string `yaml:"subject-name-strategy"`
	// AutoRegisterSchemas enables schema auto-registration (default false).
	AutoRegisterSchemas bool `yaml:"auto-register-schemas"`
	// NormalizeSchemas enables schema normalization (default false).
	NormalizeSchemas bool `yaml:"normalize-schemas"`
	// Properties are extra schema registry client properties (e.g. basic auth
	// credentials for Confluent Cloud).
	Properties map[string]string `yaml:"properties"`
}

// PublisherConfig configures a pre-built message publisher.
type PublisherConfig struct {
	// Config is the named config to use (e.g. "kafka").
	Config string `yaml:"config"`
	// Endpoint is the target topic (singular form).
	Endpoint string `yaml:"endpoint"`
	// Endpoints lists the target topics (plural form; takes precedence over
	// Endpoint when set).
	Endpoints []string `yaml:"endpoints"`
	// Type selects the publisher type: "direct", "fan-out" or "router".
	Type string `yaml:"type"`
	// Enabled enables this publisher (default: true).
	Enabled *bool `yaml:"enabled"`
	// ExcludedHeaders lists message headers excluded when publishing.
	ExcludedHeaders []string `yaml:"excluded-headers"`
	// DefaultHeaders lists message headers added when publishing.
	DefaultHeaders []DefaultHeaderConfig `yaml:"default-headers"`
	// AggregateTypes lists the aggregate names routed to this publisher, by the
	// aggregate's registered name (e.g. "order") — NOT the reflect type name.
	// Commands/events are routed by their reflect.Type name (CommandTypes/
	// EventTypes); the aggregate registry resolves a command/event type to its
	// aggregate name, which then selects the dispatcher.
	AggregateTypes []string `yaml:"aggregate-types"`
	// CommandTypes lists the concrete command types routed to this publisher, by
	// their reflect name (e.g. "order.PayOrderCommand").
	CommandTypes []string `yaml:"command-types"`
	// EventTypes lists the concrete event types routed to this publisher, by
	// their reflect name (e.g. "order.OrderPaid").
	EventTypes []string `yaml:"event-types"`
	// Serialization selects the message encoding and provider.
	Serialization SerializationConfig `yaml:"serialization"`
}

// SubscriberConfig configures a pre-built message subscriber.
type SubscriberConfig struct {
	// Config is the named config to use (e.g. "kafka").
	Config string `yaml:"config"`
	// Endpoint is the subscribed topic.
	Endpoint string `yaml:"endpoint"`
	// Enabled enables this subscriber (default: true).
	Enabled *bool `yaml:"enabled"`
	// ExcludedHeaders lists message headers excluded when consuming.
	ExcludedHeaders []string `yaml:"excluded-headers"`
	// DefaultHeaders lists message headers added when consuming.
	DefaultHeaders []DefaultHeaderConfig `yaml:"default-headers"`
	// Serialization selects the message encoding and provider.
	Serialization SerializationConfig `yaml:"serialization"`
	// Workers is the number of worker goroutines (default: 1).
	Workers int `yaml:"workers"`
	// StopTimeout is the graceful stop timeout.
	StopTimeout string `yaml:"stop-timeout"`
	// ProcessTimeout is the per-message processing timeout.
	ProcessTimeout string `yaml:"process-timeout"`
	// PollTimeout is the poll timeout duration (default: 1s).
	PollTimeout string `yaml:"poll-timeout"`
	// PollSize is the poll batch size (default: 10).
	PollSize int `yaml:"poll-size"`
	// BufferSize is the per-worker buffer size (default: 10).
	BufferSize int `yaml:"buffer-size"`
	// MaxConcurrency is the max in-flight messages per worker (default: 1).
	MaxConcurrency int `yaml:"max-concurrency"`
	// MaxThreads is the max processing threads (optional).
	MaxThreads int `yaml:"max-threads"`
	// CommitInterval is the offset commit interval (default: 1s).
	CommitInterval string `yaml:"commit-interval"`
	// IgnoreOrdering disables ordering guarantees (enables parallelism).
	IgnoreOrdering bool `yaml:"ignore-ordering"`
	// ErrorHandlers configures the error handling policies.
	ErrorHandlers []ErrorHandlerConfig `yaml:"error-handlers"`
}

// DefaultHeaderConfig is a name/value message header added by default.
type DefaultHeaderConfig struct {
	// Name is the header name.
	Name string `yaml:"name"`
	// Value is the header value.
	Value string `yaml:"value"`
}

// ErrorHandlerConfig configures a subscriber error handler.ErrorHandler.
type ErrorHandlerConfig struct {
	// OnErrors lists the error types this handler applies to.
	OnErrors []string `yaml:"on-errors"`
	// Retries is the number of retries (for RETRY action).
	Retries int `yaml:"retries"`
	// Silent suppresses error logging.
	Silent bool `yaml:"silent"`
	// Action selects the error handling action: "ignore", "retry" or "publish".
	Action string `yaml:"action"`
	// Publish configures the error re-publishing target (for PUBLISH action).
	Publish *PublisherConfig `yaml:"publish"`
	// WaitBeforeRetry configures the backoff before retrying.
	WaitBeforeRetry *BackoffDelayConfig `yaml:"wait-before-retry"`
}

// BackoffDelayConfig configures a retry backoff.ErrorHandler.BackoffDelay.
type BackoffDelayConfig struct {
	// InitialDelay is the initial backoff delay.
	InitialDelay string `yaml:"initial-delay"`
	// MaxDelay is the max backoff delay.
	MaxDelay string `yaml:"max-delay"`
	// Strategy selects the backoff strategy: "fixed", "fibonacci" or "linear".
	Strategy string `yaml:"strategy"`
}

// SerializationConfig selects the serialization encoding and provider.
type SerializationConfig struct {
	// Encoding is "binary" or "json".
	Encoding string `yaml:"encoding"`
	// Provider is "avro" or "jackson".
	Provider string `yaml:"provider"`
	// Base64 enables base64 wrapping of the serialized payload.
	Base64 bool `yaml:"base64"`
	// Compress selects the compression ("lz4" or empty for none).
	Compress string `yaml:"compress"`
	// SchemaStore configures the serialization schema store (optional), nested
	// under this `serialization`.
	SchemaStore *SchemaStoreConfig `yaml:"schema-store"`
}

// ValidateAvroBinary asserts that the serialization is avro + binary (the only
// implemented avro serialization for messaging and store persistence today).
func (s SerializationConfig) ValidateAvroBinary() error {
	provider, err := serialization.ParseProvider(s.Provider)
	if err != nil {
		return err
	}
	if provider != serialization.AVRO {
		return fmt.Errorf("serialization provider %q not supported yet (use avro)", provider)
	}
	encoding, err := serialization.ParseEncoding(s.Encoding)
	if err != nil {
		return err
	}
	if encoding != serialization.BINARY {
		return fmt.Errorf("serialization encoding %q not supported yet (use binary)", encoding)
	}
	return nil
}

// ValidateJacksonJSON asserts that the serialization is jackson + json (the only
// implemented endpoint serialization today).
func (s SerializationConfig) ValidateJacksonJSON() error {
	provider, err := serialization.ParseProvider(s.Provider)
	if err != nil {
		return err
	}
	if provider != serialization.JACKSON {
		return fmt.Errorf("serialization provider %q not supported yet (use jackson)", provider)
	}
	encoding, err := serialization.ParseEncoding(s.Encoding)
	if err != nil {
		return err
	}
	if encoding != serialization.JSON {
		return fmt.Errorf("serialization encoding %q not supported yet (use json)", encoding)
	}
	return nil
}

// MessagingConfigs aggregates the named configs declared across all buses. The
// messaging auto-configuration builds a Kafka client per unique name, so a config
// declared once is shared by every publisher/subscriber that references it.
func (c Config) MessagingConfigs() []NamedConfig {
	return c.Golphin.MessagingConfigs()
}

// MessagingConfigs aggregates the named configs declared across all buses of the
// `golphin:` block.
func (c GolphinConfig) MessagingConfigs() []NamedConfig {
	var out []NamedConfig
	out = append(out, c.CommandBus.Messaging.Configs...)
	out = append(out, c.EventBus.Messaging.Configs...)
	out = append(out, c.EventStreamBus.Messaging.Configs...)
	out = append(out, c.SnapshotBus.Messaging.Configs...)
	return out
}

// SchemaStoreConfig returns the first configured serialization schema store
// across all stores, endpoints, buses and relays, or nil when none is set.
func (c GolphinConfig) SchemaStoreConfig() *SchemaStoreConfig {
	for _, s := range c.serializationConfigs() {
		if s.SchemaStore != nil {
			return s.SchemaStore
		}
	}
	return nil
}

// serializationConfigs collects every serialization block declared in the
// `golphin:` block (stores, endpoints, publishers, subscribers and relays).
func (c GolphinConfig) serializationConfigs() []SerializationConfig {
	var out []SerializationConfig
	for _, r := range c.EventStore.Registry {
		out = append(out, r.Serialization)
	}
	for _, e := range c.EventStore.Endpoints {
		out = append(out, e.Serialization)
	}
	for _, r := range c.SnapshotStore.Registry {
		out = append(out, r.Serialization)
	}
	for _, e := range c.SnapshotStore.Endpoints {
		out = append(out, e.Serialization)
	}
	for _, p := range c.CommandBus.Messaging.Publishers {
		out = append(out, p.Serialization)
	}
	for _, s := range c.CommandBus.Messaging.Subscribers {
		out = append(out, s.Serialization)
	}
	for _, p := range c.EventBus.Messaging.Publishers {
		out = append(out, p.Serialization)
	}
	for _, s := range c.EventBus.Messaging.Subscribers {
		out = append(out, s.Serialization)
	}
	for _, p := range c.EventStreamBus.Messaging.Publishers {
		out = append(out, p.Serialization)
	}
	for _, s := range c.EventStreamBus.Messaging.Subscribers {
		out = append(out, s.Serialization)
	}
	for _, p := range c.SnapshotBus.Messaging.Publishers {
		out = append(out, p.Serialization)
	}
	for _, s := range c.SnapshotBus.Messaging.Subscribers {
		out = append(out, s.Serialization)
	}
	out = append(out, c.EventRelay.Serialization)
	out = append(out, c.SnapshotRelay.Serialization)
	return out
}

// Load reads the configuration from a YAML file.
func Load(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("config: read %s: %w", path, err)
	}
	return Parse(data)
}

// Parse decodes the configuration from YAML bytes. Unknown fields are an error
// so typos surface at startup. In strict mode (golphin.strict: true) it also
// runs Validate.
func Parse(data []byte) (Config, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return Config{}, nil
	}
	var cfg Config
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("config: parse: %w", err)
	}
	if cfg.Golphin.Strict {
		if err := cfg.Validate(); err != nil {
			return Config{}, err
		}
	}
	return cfg, nil
}

// Validate checks the configuration for structural errors: required fields that
// are missing. It is the strict-mode counterpart to the lenient defaults
// applied at bootstrap; run it explicitly (or set golphin.strict) to fail fast
// in production.
func (c Config) Validate() error {
	for _, nc := range c.Golphin.MessagingConfigs() {
		if nc.Name == "" {
			return fmt.Errorf("config: named messaging config requires a name")
		}
		if nc.Kafka != nil && len(nc.Kafka.BootstrapServers) == 0 {
			return fmt.Errorf("config: kafka config %q requires bootstrap-servers", nc.Name)
		}
	}
	for _, bus := range []struct {
		name string
		cfg  BusConfig
	}{
		{"command-bus", c.Golphin.CommandBus},
		{"event-bus", c.Golphin.EventBus},
		{"event-stream-bus", c.Golphin.EventStreamBus},
		{"snapshot-bus", c.Golphin.SnapshotBus},
	} {
		for _, p := range bus.cfg.Messaging.Publishers {
			if p.Endpoint == "" && len(p.Endpoints) == 0 {
				return fmt.Errorf("config: %s publisher (config %q) requires an endpoint", bus.name, p.Config)
			}
		}
		for _, s := range bus.cfg.Messaging.Subscribers {
			if s.Endpoint == "" {
				return fmt.Errorf("config: %s subscriber (config %q) requires an endpoint", bus.name, s.Config)
			}
		}
	}
	return nil
}
