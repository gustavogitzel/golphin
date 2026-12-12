package config

// ValidationConfig configures pre-use validation of a backend node/endpoint.
// It is used by the Kafka node validation.
type ValidationConfig struct {
	// Enabled enables validation (default: false).
	Enabled bool `yaml:"enabled"`
	// CacheTTL is the successful-validation cache TTL.
	CacheTTL string `yaml:"cache-ttl"`
	// CacheJitter is the cache TTL jitter factor (0..1).
	CacheJitter float64 `yaml:"cache-jitter"`
}

// NettyNioConfig configures connection timeouts for the S3 and DynamoDB
// backends.
type NettyNioConfig struct {
	// ReadTimeout is the socket read timeout.
	ReadTimeout string `yaml:"read-timeout"`
	// WriteTimeout is the socket write timeout.
	WriteTimeout string `yaml:"write-timeout"`
	// MaxConcurrency is the max concurrent requests.
	MaxConcurrency int `yaml:"max-concurrency"`
	// MaxPendingConnectionAcquires bounds pending connection acquisitions.
	MaxPendingConnectionAcquires int `yaml:"max-pending-connection-acquires"`
	// ConnectionTimeout is the connection establishment timeout.
	ConnectionTimeout string `yaml:"connection-timeout"`
	// ConnectionTimeToLive is the connection time-to-live.
	ConnectionTimeToLive string `yaml:"connection-time-to-live"`
	// ConnectionMaxIdleTime is the max connection idle time.
	ConnectionMaxIdleTime string `yaml:"connection-max-idle-time"`
	// ConnectionAcquisitionTimeout is the connection acquisition timeout.
	ConnectionAcquisitionTimeout string `yaml:"connection-acquisition-timeout"`
}

// AccessControlConfig configures a store's access control policies. The policy
// values are represented here as strings.
type AccessControlConfig struct {
	// Read configures the read access policy.
	Read ReadAccessControlConfig `yaml:"read"`
	// Write configures the write access policy.
	Write WriteAccessControlConfig `yaml:"write"`
}

// ReadAccessControlConfig configures the read access policy.
type ReadAccessControlConfig struct {
	// When selects the read policy: "never", "always", "missing", "fail" or
	// "missing-or-fail".
	When string `yaml:"when"`
	// AllowFailure continues the operation when the policy check fails.
	AllowFailure bool `yaml:"allow-failure"`
	// Rewrite configures the rewrite policy (event store only).
	Rewrite RewriteAccessControlConfig `yaml:"rewrite"`
}

// RewriteAccessControlConfig configures the rewrite access policy.
type RewriteAccessControlConfig struct {
	// When selects the rewrite policy: "never" or "missing".
	When string `yaml:"when"`
	// AllowFailure continues the operation when the policy check fails.
	AllowFailure bool `yaml:"allow-failure"`
}

// WriteAccessControlConfig configures the write access policy.
type WriteAccessControlConfig struct {
	// When selects the write policy: "never", "always" or "fail".
	When string `yaml:"when"`
	// AllowFailure continues the operation when the policy check fails.
	AllowFailure bool `yaml:"allow-failure"`
	// Constraints bounds the write stream size (event store only). Nil keeps the
	// default unbounded constraints.
	Constraints *WriteConstraintsConfig `yaml:"constraints"`
}

// WriteConstraintsConfig bounds the event stream size.
type WriteConstraintsConfig struct {
	// MaxEventStreamSize is the max number of events in a stream.
	MaxEventStreamSize int64 `yaml:"max-event-stream-size"`
	// MaxEventStreamVersionSize is the max number of versioned events.
	MaxEventStreamVersionSize int `yaml:"max-event-stream-version-size"`
	// MaxEventStreamVersionSizeInBytes is the max serialized size in bytes.
	MaxEventStreamVersionSizeInBytes int `yaml:"max-event-stream-version-size-in-bytes"`
}
