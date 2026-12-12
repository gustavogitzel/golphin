package snapshotbus

import (
	"context"
	"fmt"
	"time"

	"github.com/gustavogitzel/golphin"
)

// AggregateRegistry is the minimal interface the snapshot bus consumes.
type AggregateRegistry interface {
	FindByName(name string) (golphin.AggregateMetadata, error)
	FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error)
}

// SnapshotDispatcherRegistry routes snapshots to dispatchers.
type SnapshotDispatcherRegistry[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] interface {
	Dispatch(ctx context.Context, snapshot golphin.AggregateSnapshot[ID, A]) error
}

// snapshotDispatcherRegistry resolves the dispatcher for a snapshot,
// routing by aggregate type then default.
type snapshotDispatcherRegistry[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	aggregateRegistry          AggregateRegistry
	defaultDispatcher          SnapshotDispatcher[ID, A]
	dispatchersByAggregateType map[string]SnapshotDispatcher[ID, A]
	middlewares                []SnapshotDispatcherMiddleware[ID, A]
}

// SnapshotDispatcherOption configures a snapshotDispatcherRegistry.
type SnapshotDispatcherOption[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] func(*snapshotDispatcherRegistryConfig[ID, A]) error

type snapshotDispatcherRegistryConfig[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	aggregateRegistry          AggregateRegistry
	defaultDispatcher          SnapshotDispatcher[ID, A]
	dispatchersByAggregateType map[string]SnapshotDispatcher[ID, A]
	middlewares                []SnapshotDispatcherMiddleware[ID, A]
}

// WithDefaultSnapshotDispatcher registers the fallback dispatcher.
func WithDefaultSnapshotDispatcher[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](d SnapshotDispatcher[ID, A]) SnapshotDispatcherOption[ID, A] {
	return func(c *snapshotDispatcherRegistryConfig[ID, A]) error {
		c.defaultDispatcher = d
		return nil
	}
}

// WithSnapshotDispatcherForAggregate registers a dispatcher for an aggregate
// type.
func WithSnapshotDispatcherForAggregate[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](aggregateType string, d SnapshotDispatcher[ID, A]) SnapshotDispatcherOption[ID, A] {
	return func(c *snapshotDispatcherRegistryConfig[ID, A]) error {
		if _, ok := c.dispatchersByAggregateType[aggregateType]; ok {
			return fmt.Errorf("aggregate type %q already has a snapshot dispatcher", aggregateType)
		}
		c.dispatchersByAggregateType[aggregateType] = d
		return nil
	}
}

// WithSnapshotDispatcherMiddleware adds snapshot dispatcher middlewares.
func WithSnapshotDispatcherMiddleware[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ds ...SnapshotDispatcherMiddleware[ID, A]) SnapshotDispatcherOption[ID, A] {
	return func(c *snapshotDispatcherRegistryConfig[ID, A]) error {
		c.middlewares = append(c.middlewares, ds...)
		return nil
	}
}

// NewSnapshotDispatcherRegistry builds the registry, validating that every
// aggregate type with a dispatcher is registered in the aggregate registry.
func NewSnapshotDispatcherRegistry[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](aggregateRegistry AggregateRegistry, opts ...SnapshotDispatcherOption[ID, A]) (SnapshotDispatcherRegistry[ID, A], error) {
	cfg := &snapshotDispatcherRegistryConfig[ID, A]{
		aggregateRegistry:          aggregateRegistry,
		dispatchersByAggregateType: map[string]SnapshotDispatcher[ID, A]{},
	}
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, err
		}
	}
	for aggregateType := range cfg.dispatchersByAggregateType {
		if _, err := aggregateRegistry.FindByName(aggregateType); err != nil {
			return nil, fmt.Errorf("aggregate type %q: %w", aggregateType, err)
		}
	}
	return &snapshotDispatcherRegistry[ID, A]{
		aggregateRegistry:          cfg.aggregateRegistry,
		defaultDispatcher:          cfg.defaultDispatcher,
		dispatchersByAggregateType: cfg.dispatchersByAggregateType,
		middlewares:                cfg.middlewares,
	}, nil
}

// Dispatch resolves the dispatcher for the snapshot and executes it.
func (r *snapshotDispatcherRegistry[ID, A]) Dispatch(ctx context.Context, snapshot golphin.AggregateSnapshot[ID, A]) error {
	dispatched, dispatcher, err := r.prepare(snapshot)
	if err != nil {
		return err
	}
	execution := SnapshotDispatchFunc[ID, A](func(ctx context.Context, s DispatchedSnapshot[ID, A]) error {
		return dispatcher.Dispatch(ctx, s)
	})
	for i := len(r.middlewares) - 1; i >= 0; i-- {
		execution = r.middlewares[i](execution)
	}
	return execution(ctx, dispatched)
}

func (r *snapshotDispatcherRegistry[ID, A]) prepare(snapshot golphin.AggregateSnapshot[ID, A]) (DispatchedSnapshot[ID, A], SnapshotDispatcher[ID, A], error) {
	metadata, err := r.aggregateRegistry.FindByAggregateID(snapshot.Root.ID())
	if err != nil {
		return DispatchedSnapshot[ID, A]{}, nil, err
	}
	key, err := metadata.KeyOf(snapshot.Root.ID())
	if err != nil {
		return DispatchedSnapshot[ID, A]{}, nil, err
	}
	dispatcher, err := r.resolve(metadata)
	if err != nil {
		return DispatchedSnapshot[ID, A]{}, nil, err
	}
	return DispatchedSnapshot[ID, A]{
		Snapshot:     snapshot,
		DispatchedOn: time.Now(),
		AggregateKey: key,
	}, dispatcher, nil
}

// resolve picks the dispatcher by aggregate type, then default.
func (r *snapshotDispatcherRegistry[ID, A]) resolve(metadata golphin.AggregateMetadata) (SnapshotDispatcher[ID, A], error) {
	if d, ok := r.dispatchersByAggregateType[metadata.Name]; ok {
		return d, nil
	}
	if r.defaultDispatcher != nil {
		return r.defaultDispatcher, nil
	}
	return nil, SnapshotDispatcherNotFoundError{AggregateType: metadata.Name}
}
