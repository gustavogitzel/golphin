package schemaregistry

import (
	"errors"
	"strings"

	cschemaregistry "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"

	"github.com/gustavogitzel/golphin/logging"
)

// Option configures a SchemaRegistry.
type Option func(*Config)

// Config holds the configuration of a SchemaRegistry.
// AutoRegisterSchemas and NormalizeSchemas default to false: Go booleans have
// no unset state. Setting a functional option twice simply wins by last write.
type Config struct {
	baseURL               string
	autoRegisterSchemas   bool
	normalizeSchemas      bool
	subjectNameStrategy   SubjectNameStrategy
	properties            map[string]string
	checkConnectionOnInit bool
	logger                logging.Logger
}

// WithBaseURL sets the schema registry base URL (required).
func WithBaseURL(baseURL string) Option {
	return func(c *Config) { c.baseURL = baseURL }
}

// WithAutoRegisterSchemas enables auto-registration of schemas on lookup.
func WithAutoRegisterSchemas(autoRegisterSchemas bool) Option {
	return func(c *Config) { c.autoRegisterSchemas = autoRegisterSchemas }
}

// WithNormalizeSchemas enables schema normalization.
func WithNormalizeSchemas(normalizeSchemas bool) Option {
	return func(c *Config) { c.normalizeSchemas = normalizeSchemas }
}

// WithSubjectNameStrategy sets the subject name strategy (required).
func WithSubjectNameStrategy(strategy SubjectNameStrategy) Option {
	return func(c *Config) { c.subjectNameStrategy = strategy }
}

// WithProperties merges additional schema registry client properties.
func WithProperties(properties map[string]string) Option {
	return func(c *Config) {
		for k, v := range properties {
			c.properties[k] = v
		}
	}
}

// WithCheckConnectionOnInit toggles the connection check on initialization
// (default true).
func WithCheckConnectionOnInit(check bool) Option {
	return func(c *Config) { c.checkConnectionOnInit = check }
}

// WithLogger sets the logger used by the registry.
func WithLogger(l logging.Logger) Option {
	return func(c *Config) { c.logger = l }
}

// NewSchemaRegistry builds a SchemaRegistry. The base URL and subject name
// strategy are required.
func NewSchemaRegistry(opts ...Option) (SchemaRegistry, error) {
	cfg := Config{
		properties:            make(map[string]string),
		checkConnectionOnInit: true,
		logger:                logging.Noop,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.baseURL == "" {
		return nil, errors.New("base url must be configured")
	}
	if cfg.subjectNameStrategy == subjectNameStrategyUnknown {
		return nil, errors.New("subject name strategy must be configured")
	}
	client, err := cschemaregistry.NewClient(buildConfluentConfig(cfg.baseURL, cfg.properties))
	if err != nil {
		return nil, err
	}
	impl := newSchemaRegistry(client, cfg)
	if cfg.checkConnectionOnInit {
		if err := impl.checkConnection(); err != nil {
			_ = client.Close()
			return nil, err
		}
	}
	return impl, nil
}

// newSchemaRegistry builds the implementation from an already-created client.
// It is shared by NewSchemaRegistry and the unit tests.
func newSchemaRegistry(client schemaRegistryClient, cfg Config) *schemaRegistry {
	return &schemaRegistry{
		client:              client,
		autoRegisterSchemas: cfg.autoRegisterSchemas,
		normalizeSchemas:    cfg.normalizeSchemas,
		subjectNameStrategy: cfg.subjectNameStrategy,
		logger:              cfg.logger,
	}
}

// buildConfluentConfig builds a Confluent schema registry config from the base
// URL and properties. Only basic auth is translated (the Confluent Go client
// exposes the URL and authentication through constructors, not arbitrary
// properties).
func buildConfluentConfig(baseURL string, properties map[string]string) *cschemaregistry.Config {
	if userInfo, ok := properties["schema.registry.basic.auth.user.info"]; ok {
		if user, pass, found := strings.Cut(userInfo, ":"); found {
			return cschemaregistry.NewConfigWithBasicAuthentication(baseURL, user, pass)
		}
	}
	return cschemaregistry.NewConfig(baseURL)
}
