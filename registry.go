package golphin

import (
	"reflect"
	"regexp"
	"strings"
)

// AggregateIDFactory rebuilds an AggregateID from its string form.
type AggregateIDFactory func(string) AggregateID

// AggregateMetadata describes a registered aggregate.
type AggregateMetadata struct {
	Name      string
	IDType    reflect.Type // concrete AggregateID type, used to route ids back to metadata
	IDFactory AggregateIDFactory
}

// KeyOf builds the AggregateKey for the given id, validating that the id's
// concrete type matches the type registered for this aggregate (mirrors Koffee's
// `aggregateIdClass == aggregateId::class` check).
func (m AggregateMetadata) KeyOf(id AggregateID) (AggregateKey, error) {
	if reflect.TypeOf(id) != m.IDType {
		return AggregateKey{}, AggregateIDTypeMismatchError{IDType: reflect.TypeOf(id).String(), Name: m.Name}
	}
	return AggregateKey{AggregateType: m.Name, AggregateID: id.String()}, nil
}

var namePattern = regexp.MustCompile(`^[a-z0-9_]+$`)

// registryConfig accumulates registrations during construction.
type registryConfig struct {
	byName   map[string]AggregateMetadata
	byIDType map[reflect.Type]AggregateMetadata
}

// RegistryOption configures an AggregateRegistry.
type RegistryOption func(*registryConfig) error

// Register registers an aggregate under the given name. The concrete AggregateID
// type ID is captured via reflect.TypeFor[ID] and used to route ids back to their
// metadata (the id no longer carries its aggregate type name).
func Register[ID AggregateID](name string, idFactory func(string) ID) RegistryOption {
	return func(c *registryConfig) error {
		if !namePattern.MatchString(name) {
			return InvalidNameError{Name: name}
		}
		for k := range c.byName {
			if strings.EqualFold(k, name) {
				return DuplicateNameError{Name: name}
			}
		}
		idType := reflect.TypeFor[ID]()
		c.byName[name] = AggregateMetadata{
			Name:      name,
			IDType:    idType,
			IDFactory: func(s string) AggregateID { return idFactory(s) },
		}
		c.byIDType[idType] = c.byName[name]
		return nil
	}
}

// AggregateRegistry centralizes routing by aggregate name and by id type.
type AggregateRegistry struct {
	byName   map[string]AggregateMetadata
	byIDType map[reflect.Type]AggregateMetadata
}

// NewAggregateRegistry builds the registry applying the given options
// (registrations). Returns ErrEmptyRegistry when no aggregate is registered.
func NewAggregateRegistry(opts ...RegistryOption) (*AggregateRegistry, error) {
	c := &registryConfig{byName: map[string]AggregateMetadata{}, byIDType: map[reflect.Type]AggregateMetadata{}}
	for _, opt := range opts {
		if err := opt(c); err != nil {
			return nil, err
		}
	}
	if len(c.byName) == 0 {
		return nil, ErrEmptyRegistry
	}
	return &AggregateRegistry{byName: c.byName, byIDType: c.byIDType}, nil
}

// EmptyAggregateRegistry returns a registry with no aggregates.
func EmptyAggregateRegistry() *AggregateRegistry {
	return &AggregateRegistry{byName: map[string]AggregateMetadata{}, byIDType: map[reflect.Type]AggregateMetadata{}}
}

// FindByName returns the metadata of the aggregate.
func (r *AggregateRegistry) FindByName(name string) (AggregateMetadata, error) {
	m, ok := r.byName[name]
	if !ok {
		return AggregateMetadata{}, AggregateMetadataNotFoundError{Name: name}
	}
	return m, nil
}

// FindByNameOrNil returns the metadata or nil when not registered.
func (r *AggregateRegistry) FindByNameOrNil(name string) *AggregateMetadata {
	m, ok := r.byName[name]
	if !ok {
		return nil
	}
	return &m
}

// FindByAggregateID returns the metadata of the aggregate for the given id,
// routing by the id's concrete type (reflect.TypeOf).
func (r *AggregateRegistry) FindByAggregateID(id AggregateID) (AggregateMetadata, error) {
	m, ok := r.byIDType[reflect.TypeOf(id)]
	if !ok {
		return AggregateMetadata{}, AggregateMetadataNotFoundError{Name: reflect.TypeOf(id).String()}
	}
	return m, nil
}

// FindByAggregateIDOrNil returns the metadata or nil when not registered.
func (r *AggregateRegistry) FindByAggregateIDOrNil(id AggregateID) *AggregateMetadata {
	m, ok := r.byIDType[reflect.TypeOf(id)]
	if !ok {
		return nil
	}
	return &m
}

// Len returns the number of registered aggregates.
func (r *AggregateRegistry) Len() int { return len(r.byName) }
