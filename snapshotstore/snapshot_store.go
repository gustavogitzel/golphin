// Package snapshotstore persists aggregate snapshots and exposes load/append
// operations through a registry, with access control and decorator extension
// points.
package snapshotstore

import (
	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/serialization"
)

// SnapshotStore saves and loads aggregate snapshots through a
// SnapshotRepository, applying access control and serialization.
// Because Go interfaces cannot declare generic methods, the generic operations
// (SaveSnapshot, FindSnapshot, ...) are package-level generic functions that
// take *SnapshotStore, instead of methods on an interface.
type SnapshotStore struct {
	id                  SnapshotStoreID
	priority            int
	accessControl       SnapshotStoreAccessControl
	repository          SnapshotRepository
	serializer          serialization.Serializer
	deserializer        serialization.Deserializer
	aggregateRegistry   *golphin.AggregateRegistry
	supportedAggregates map[string]struct{}
	middlewares         []SnapshotStoreMiddleware
}

// ID returns the store id.
func (s *SnapshotStore) ID() SnapshotStoreID { return s.id }

// Priority returns the store priority (lower is consulted first).
func (s *SnapshotStore) Priority() int { return s.priority }

// AccessControl returns the store's access control configuration.
func (s *SnapshotStore) AccessControl() SnapshotStoreAccessControl { return s.accessControl }

// SupportedAggregates returns the set of aggregate type names supported by the
// store.
func (s *SnapshotStore) SupportedAggregates() map[string]struct{} { return s.supportedAggregates }

// SnapshotStoreConfig configures a SnapshotStore.
type SnapshotStoreConfig struct {
	ID                  SnapshotStoreID
	Priority            int
	AccessControl       SnapshotStoreAccessControl
	Repository          SnapshotRepository
	Serializer          serialization.Serializer
	Deserializer        serialization.Deserializer
	AggregateRegistry   *golphin.AggregateRegistry
	SupportedAggregates map[string]struct{}
	Middlewares         []SnapshotStoreMiddleware
}

// NewSnapshotStore builds a validated SnapshotStore. ID, repository, serializer,
// deserializer, aggregateRegistry and at least one supported aggregate are
// required. Priority defaults to 0 (a valid priority); AccessControl defaults to
// a fail-closed configuration (read/write Never).
func NewSnapshotStore(cfg SnapshotStoreConfig) (*SnapshotStore, error) {
	if cfg.ID == "" {
		return nil, ErrSnapshotStoreIDRequired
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
	return &SnapshotStore{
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
