// Package eventstore is the append-only event store: it persists event streams
// and exposes read/append operations through a registry, with access control and
// decorator extension points.
package eventstore

import (
	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/serialization"
)

// EventStore appends and loads event streams through an EventStreamRepository,
// applying access control, size limits and serialization.
// Because Go interfaces cannot declare generic methods, the generic operations
// (AppendToStream, LoadEventStream, ...) are package-level generic functions
// that take *EventStore, instead of methods on an interface.
type EventStore struct {
	id                  EventStoreID
	priority            int
	accessControl       EventStoreAccessControl
	repository          EventStreamRepository
	serializer          serialization.CollectionSerializer
	deserializer        serialization.CollectionDeserializer
	aggregateRegistry   *golphin.AggregateRegistry
	supportedAggregates map[string]struct{}
	middlewares         []EventStoreMiddleware
}

// ID returns the store id.
func (s *EventStore) ID() EventStoreID { return s.id }

// Priority returns the store priority (lower is consulted first).
func (s *EventStore) Priority() int { return s.priority }

// AccessControl returns the store's access control configuration.
func (s *EventStore) AccessControl() EventStoreAccessControl { return s.accessControl }

// SupportedAggregates returns the set of aggregate type names supported by the
// store.
func (s *EventStore) SupportedAggregates() map[string]struct{} { return s.supportedAggregates }

// EventStoreConfig configures an EventStore.
type EventStoreConfig struct {
	ID                  EventStoreID
	Priority            int
	AccessControl       EventStoreAccessControl
	Repository          EventStreamRepository
	Serializer          serialization.CollectionSerializer
	Deserializer        serialization.CollectionDeserializer
	AggregateRegistry   *golphin.AggregateRegistry
	SupportedAggregates map[string]struct{}
	Middlewares         []EventStoreMiddleware
}

// NewEventStore builds a validated EventStore. ID, repository, serializer,
// deserializer, aggregateRegistry and at least one supported aggregate are
// required. Priority defaults to 0 (a valid priority); AccessControl defaults to
// a fail-closed configuration (read/write Never) — Go has no unset state for
// ints/structs, so the "required" semantics are relaxed here.
func NewEventStore(cfg EventStoreConfig) (*EventStore, error) {
	if cfg.ID == "" {
		return nil, ErrEventStoreIDRequired
	}
	if cfg.Repository == nil {
		return nil, ErrRepositoryRequired
	}
	if cfg.Serializer == nil {
		return nil, ErrSerializerRequired
	}
	if cfg.Deserializer == nil {
		return nil, ErrDeserializerRequired
	}
	if cfg.AggregateRegistry == nil {
		return nil, ErrAggregateRegistryRequired
	}
	if len(cfg.SupportedAggregates) == 0 {
		return nil, ErrNoSupportedAggregates
	}
	return &EventStore{
		id:                  cfg.ID,
		priority:            cfg.Priority,
		accessControl:       cfg.AccessControl,
		repository:          cfg.Repository,
		serializer:          cfg.Serializer,
		deserializer:        cfg.Deserializer,
		aggregateRegistry:   cfg.AggregateRegistry,
		supportedAggregates: cfg.SupportedAggregates,
		middlewares:         cfg.Middlewares,
	}, nil
}
