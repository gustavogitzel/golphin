package schemastore

import (
	"context"
	"errors"

	"github.com/gustavogitzel/golphin/serialization"
)

// schemaStore is the default SchemaStore implementation.
type schemaStore struct {
	repository SchemaRepository
	checker    serialization.SchemaCompatibilityChecker
	registerMW []RegisterMiddleware
	getMW      []GetMiddleware
}

// NewSchemaStore builds a SchemaStore from a repository and a compatibility
// checker, applying the given middlewares. It fails when the repository or
// checker is nil, keeping the constructor signature symmetric with
// NewSchemaRegistry.
func NewSchemaStore(repository SchemaRepository, checker serialization.SchemaCompatibilityChecker, opts ...Option) (SchemaStore, error) {
	if repository == nil {
		return nil, errors.New("schema repository must be configured")
	}
	if checker == nil {
		return nil, errors.New("schema compatibility checker must be configured")
	}
	o := options{}
	for _, opt := range opts {
		opt(&o)
	}
	return &schemaStore{
		repository: repository,
		checker:    checker,
		registerMW: o.registerMiddlewares,
		getMW:      o.getMiddlewares,
	}, nil
}

// Register saves the schema definition after validating compatibility, unless
// the checker does not support the key's encoding+provider.
func (s *schemaStore) Register(ctx context.Context, key serialization.SchemaKey, definition serialization.SchemaDefinition, mode serialization.SchemaCompatibilityMode) error {
	if !s.checker.Supports(key.Encoding, key.Provider) {
		return nil
	}
	execution := RegisterFunc(s.registerExecution)
	for i := len(s.registerMW) - 1; i >= 0; i-- {
		execution = s.registerMW[i](execution)
	}
	return execution(ctx, key, definition, mode)
}

func (s *schemaStore) registerExecution(ctx context.Context, key serialization.SchemaKey, definition serialization.SchemaDefinition, mode serialization.SchemaCompatibilityMode) error {
	id, err := SchemaIDFromKey(key)
	if err != nil {
		return err
	}
	version := key.SchemaVersion

	registered, err := s.repository.Get(ctx, id, version)
	if err != nil {
		return err
	}
	if registered != "" {
		return checkSchemaConsistency(id, version, definition, registered)
	}

	versions, err := s.repository.ListVersions(ctx, id)
	if err != nil {
		return err
	}
	if err := s.checker.CheckCompatibility(key, definition, versions, mode); err != nil {
		return err
	}
	if err := s.repository.Save(ctx, id, version, definition); err != nil {
		var conc SchemaConcurrencyError
		if errors.As(err, &conc) {
			return checkSchemaConsistency(id, version, definition, conc.RegisteredSchemaDefinition)
		}
		return err
	}
	return nil
}

// Get returns the schema definition for a key, unless the checker does not
// support the key's encoding+provider.
func (s *schemaStore) Get(ctx context.Context, key serialization.SchemaKey) (serialization.SchemaDefinition, error) {
	if !s.checker.Supports(key.Encoding, key.Provider) {
		return "", nil
	}
	execution := GetFunc(s.getExecution)
	for i := len(s.getMW) - 1; i >= 0; i-- {
		execution = s.getMW[i](execution)
	}
	return execution(ctx, key)
}

func (s *schemaStore) getExecution(ctx context.Context, key serialization.SchemaKey) (serialization.SchemaDefinition, error) {
	id, err := SchemaIDFromKey(key)
	if err != nil {
		return "", err
	}
	version := key.SchemaVersion

	definition, err := s.repository.Get(ctx, id, version)
	if err != nil {
		return "", err
	}
	if definition == "" {
		return "", SchemaNotFoundError{ID: id, Version: version}
	}
	return definition, nil
}

func checkSchemaConsistency(id SchemaID, version serialization.SchemaVersion, definition, registered serialization.SchemaDefinition) error {
	if definition != registered {
		return SchemaConflictError{ID: id, Version: version}
	}
	return nil
}

// options holds the middlewares configured via functional options.
type options struct {
	registerMiddlewares []RegisterMiddleware
	getMiddlewares      []GetMiddleware
}

// Option configures a SchemaStore.
type Option func(*options)

// WithRegisterMiddleware appends a register middleware.
func WithRegisterMiddleware(m RegisterMiddleware) Option {
	return func(o *options) { o.registerMiddlewares = append(o.registerMiddlewares, m) }
}

// WithGetMiddleware appends a get middleware.
func WithGetMiddleware(m GetMiddleware) Option {
	return func(o *options) { o.getMiddlewares = append(o.getMiddlewares, m) }
}

// WithCache appends a shared cache as both register and get middleware.
func WithCache(c *Cache) Option {
	return func(o *options) {
		o.registerMiddlewares = append(o.registerMiddlewares, c.RegisterMiddleware())
		o.getMiddlewares = append(o.getMiddlewares, c.GetMiddleware())
	}
}
