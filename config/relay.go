package config

// QueryBusConfig configures the query bus (read side). The query bus is always
// in-memory in golphin; only the dispatcher routing is configurable.
type QueryBusConfig struct {
	// InMemory configures the in-memory dispatchers.
	InMemory QueryInMemoryConfig `yaml:"in-memory"`
}

// QueryInMemoryConfig configures the query bus in-memory dispatchers.
type QueryInMemoryConfig struct {
	// Dispatchers lists the in-memory dispatchers, each routing a set of query
	// types locally.
	Dispatchers []QueryDispatcherConfig `yaml:"dispatchers"`
}

// QueryDispatcherConfig configures a single query bus in-memory dispatcher.
type QueryDispatcherConfig struct {
	// QueryTypes lists the concrete query types handled in-memory, by their
	// reflect name (e.g. "order.FindOrderByIdQuery").
	QueryTypes []string `yaml:"query-types"`
}

// SnapshotterConfig configures the snapshotter (thresholds + endpoints).
type SnapshotterConfig struct {
	// Thresholds lists the snapshot thresholds (per aggregate type).
	Thresholds []SnapshotterThresholdConfig `yaml:"thresholds"`
	// Endpoints lists the HTTP endpoints to expose.
	Endpoints []RelayEndpointConfig `yaml:"endpoints"`
}

// SnapshotterThresholdConfig configures a snapshot threshold.
type SnapshotterThresholdConfig struct {
	// Threshold is the number of versions between snapshots.
	Threshold int `yaml:"threshold"`
	// AggregateType is the aggregate type name.
	AggregateType string `yaml:"aggregate-type"`
}

// RelayEndpointConfig configures a relay/snapshotter HTTP endpoint.
type RelayEndpointConfig struct {
	// BasePath is the URL prefix.
	BasePath string `yaml:"base-path"`
	// AggregateType is the aggregate type name.
	AggregateType string `yaml:"aggregate-type"`
}

// EventRelayConfig configures the event relay (outbox pattern for events).
type EventRelayConfig struct {
	// Enabled enables the event relay.
	Enabled bool `yaml:"enabled"`
	// InstanceTTL is the relay instance lease TTL.
	InstanceTTL string `yaml:"instance-ttl"`
	// Workers is the number of relay workers.
	Workers int `yaml:"workers"`
	// BatchSize is the relay batch size.
	BatchSize int `yaml:"batch-size"`
	// WorkerDelays configures the worker polling backoffs.
	WorkerDelays RelayDelaysConfig `yaml:"worker-delays"`
	// RefreshPartitionsDelays configures the partition refresh backoffs.
	RefreshPartitionsDelays RelayDelaysConfig `yaml:"refresh-partitions-delays"`
	// PurgeExpiredInstancesAfter is the TTL before purging expired instances.
	PurgeExpiredInstancesAfter string `yaml:"purge-expired-instances-after"`
	// Persistence configures the relay persistence backend.
	Persistence RelayPersistenceConfig `yaml:"persistence"`
	// Serialization configures the relay serialization.
	Serialization SerializationConfig `yaml:"serialization"`
	// Endpoints lists the HTTP endpoints to expose.
	Endpoints []RelayEndpointConfig `yaml:"endpoints"`
}

// SnapshotRelayConfig configures the snapshot relay (outbox pattern for
// snapshots).
type SnapshotRelayConfig struct {
	// Enabled enables the snapshot relay.
	Enabled bool `yaml:"enabled"`
	// InstanceTTL is the relay instance lease TTL.
	InstanceTTL string `yaml:"instance-ttl"`
	// Workers is the number of relay workers.
	Workers int `yaml:"workers"`
	// BatchSize is the relay batch size.
	BatchSize int `yaml:"batch-size"`
	// WorkerDelays configures the worker polling backoffs.
	WorkerDelays RelayDelaysConfig `yaml:"worker-delays"`
	// RefreshPartitionsDelays configures the partition refresh backoffs.
	RefreshPartitionsDelays RelayDelaysConfig `yaml:"refresh-partitions-delays"`
	// PurgeExpiredInstancesAfter is the TTL before purging expired instances.
	PurgeExpiredInstancesAfter string `yaml:"purge-expired-instances-after"`
	// Persistence configures the relay persistence backend.
	Persistence RelayPersistenceConfig `yaml:"persistence"`
	// Serialization configures the relay serialization.
	Serialization SerializationConfig `yaml:"serialization"`
	// Endpoints lists the HTTP endpoints to expose.
	Endpoints []RelayEndpointConfig `yaml:"endpoints"`
}

// RelayDelaysConfig configures the relay backoffs (default/empty/error).
type RelayDelaysConfig struct {
	// DefaultDelay is the default backoff.
	DefaultDelay RelayBackoffConfig `yaml:"default-delay"`
	// EmptyDelay is the backoff when there is no work.
	EmptyDelay RelayBackoffConfig `yaml:"empty-delay"`
	// ErrorDelay is the backoff on error.
	ErrorDelay RelayBackoffConfig `yaml:"error-delay"`
}

// RelayBackoffConfig configures a relay backoff.
type RelayBackoffConfig struct {
	// InitialDelay is the initial backoff delay.
	InitialDelay string `yaml:"initial-delay"`
	// MaxDelay is the max backoff delay.
	MaxDelay string `yaml:"max-delay"`
	// Strategy selects the backoff strategy: "fixed", "fibonacci" or "linear".
	Strategy string `yaml:"strategy"`
}

// RelayPersistenceConfig configures the relay persistence backend (r2dbc or
// scylla).
type RelayPersistenceConfig struct {
	// ValidateSchemaOnInit validates the relay schema at startup.
	ValidateSchemaOnInit bool `yaml:"validate-schema-on-init"`
	// R2dbc configures the R2DBC (PostgreSQL) backend.
	R2dbc *RelayR2dbcPersistenceConfig `yaml:"r2dbc"`
	// Scylla configures the Scylla/Cassandra backend.
	Scylla *RelayScyllaPersistenceConfig `yaml:"scylla"`
}

// RelayR2dbcPersistenceConfig configures the R2DBC relay backend.
type RelayR2dbcPersistenceConfig struct {
	// Postgresql configures the PostgreSQL backend.
	Postgresql RelayPostgresqlPersistenceConfig `yaml:"postgresql"`
}

// RelayPostgresqlPersistenceConfig configures the PostgreSQL relay backend.
type RelayPostgresqlPersistenceConfig struct {
	// TableName is the table backing the relay outbox.
	TableName string `yaml:"table-name"`
	// CdcTableName is the change-data-capture table (event relay only).
	CdcTableName string `yaml:"cdc-table-name"`
}

// RelayScyllaPersistenceConfig configures the Scylla relay backend.
type RelayScyllaPersistenceConfig struct {
	// TableName is the table backing the relay outbox.
	TableName string `yaml:"table-name"`
	// KeyspaceName is the Scylla keyspace.
	KeyspaceName string `yaml:"keyspace-name"`
}
