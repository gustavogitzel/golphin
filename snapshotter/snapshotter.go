// Package snapshotter takes snapshots of event-sourced aggregates once enough
// versions have accumulated since the latest snapshot.
package snapshotter

import (
	"context"
	"errors"
	"fmt"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

// takeSnapshotFunc loads the aggregate identified by aggregateID and saves its
// snapshot to the given snapshot store registry, swallowing concurrency errors.
// It is type-erased: the concrete aggregate id/root types are captured at
// registration time (see NewThreshold).
type takeSnapshotFunc func(ctx context.Context, snapshotStore *snapshotstore.SnapshotStoreRegistry, aggregateID golphin.AggregateID) error

// Threshold describes when to snapshot one aggregate root type: a snapshot is
// taken when (latestEventStreamVersion - latestSnapshotVersion) >= Value.
type Threshold struct {
	AggregateName string
	Value         int
	takeSnapshot  takeSnapshotFunc
}

// NewThreshold registers a snapshot threshold for the aggregate root type of A,
// backed by repository (which loads the aggregate at its latest version).
// Because Go interfaces cannot declare generic methods, the concrete id/root
// types are captured in a type-erased closure here, keyed by the aggregate root
// type.
func NewThreshold[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](
	aggregateName string,
	repository golphin.AggregateRepository[ID, A],
	value int,
) (Threshold, error) {
	if aggregateName == "" {
		return Threshold{}, ErrAggregateNameRequired
	}
	if value <= 0 {
		return Threshold{}, fmt.Errorf("threshold for aggregate %q must be greater than 0", aggregateName)
	}
	return Threshold{
		AggregateName: aggregateName,
		Value:         value,
		takeSnapshot: func(ctx context.Context, snapshotStore *snapshotstore.SnapshotStoreRegistry, aggregateID golphin.AggregateID) error {
			// The aggregate id type is guaranteed by FindByAggregateID (the id
			// resolves to this threshold's name only when its concrete type is
			// the type this threshold was registered for).
			id := aggregateID.(ID)
			instance, err := repository.Load(ctx, id)
			if errors.Is(err, golphin.ErrAggregateNotFound) {
				return nil
			}
			if err != nil {
				return err
			}
			if instance.Version.IsZero() {
				return nil
			}
			err = snapshotstore.RegistrySaveSnapshot[ID, A](ctx, snapshotStore, golphin.TakeSnapshot(instance))
			var ce snapshotstore.SnapshotStoreConcurrencyError
			if errors.As(err, &ce) {
				// It is fine: the snapshot has already been saved.
				return nil
			}
			return err
		},
	}, nil
}

// Snapshotter takes snapshots of aggregates once enough versions have
// accumulated.
// Because Go interfaces cannot declare generic methods, TakeSnapshotIfNeeded is
// a method on the non-generic Snapshotter; the generic id/root types are
// captured when each Threshold is registered (see NewThreshold).
type Snapshotter struct {
	eventStoreRegistry    *eventstore.EventStoreRegistry
	snapshotStoreRegistry *snapshotstore.SnapshotStoreRegistry
	aggregateRegistry     *golphin.AggregateRegistry
	thresholds            map[string]Threshold
	middlewares           []SnapshotterMiddleware
}

// SnapshotterConfig configures a Snapshotter.
type SnapshotterConfig struct {
	EventStoreRegistry    *eventstore.EventStoreRegistry
	SnapshotStoreRegistry *snapshotstore.SnapshotStoreRegistry
	AggregateRegistry     *golphin.AggregateRegistry
	Thresholds            []Threshold
	Middlewares           []SnapshotterMiddleware
}

// NewSnapshotter builds a validated Snapshotter. The event store, snapshot
// store and aggregate registries are required, as is at least one threshold.
// Each threshold must reference an aggregate registered in the aggregate
// registry, and duplicate threshold aggregate names are rejected.
func NewSnapshotter(cfg SnapshotterConfig) (*Snapshotter, error) {
	if cfg.EventStoreRegistry == nil {
		return nil, ErrEventStoreRegistryRequired
	}
	if cfg.SnapshotStoreRegistry == nil {
		return nil, ErrSnapshotStoreRegistryRequired
	}
	if cfg.AggregateRegistry == nil {
		return nil, ErrAggregateRegistryRequired
	}
	if len(cfg.Thresholds) == 0 {
		return nil, ErrNoThresholds
	}

	thresholds := make(map[string]Threshold, len(cfg.Thresholds))
	for _, threshold := range cfg.Thresholds {
		if _, ok := thresholds[threshold.AggregateName]; ok {
			return nil, fmt.Errorf("aggregate %q already has a threshold", threshold.AggregateName)
		}
		if _, err := cfg.AggregateRegistry.FindByName(threshold.AggregateName); err != nil {
			return nil, fmt.Errorf("aggregate %q: %w", threshold.AggregateName, err)
		}
		thresholds[threshold.AggregateName] = threshold
	}

	return &Snapshotter{
		eventStoreRegistry:    cfg.EventStoreRegistry,
		snapshotStoreRegistry: cfg.SnapshotStoreRegistry,
		aggregateRegistry:     cfg.AggregateRegistry,
		thresholds:            thresholds,
		middlewares:           cfg.Middlewares,
	}, nil
}

// TakeSnapshotIfNeeded snapshots the aggregate identified by aggregateID when
// the number of versions accumulated since its latest snapshot reaches the
// threshold registered for its aggregate type. It is a no-op otherwise.
func (s *Snapshotter) TakeSnapshotIfNeeded(ctx context.Context, aggregateID golphin.AggregateID) error {
	metadata, err := s.aggregateRegistry.FindByAggregateID(aggregateID)
	if err != nil {
		return err
	}
	threshold, ok := s.thresholds[metadata.Name]
	if !ok {
		return ThresholdNotFoundError{AggregateName: metadata.Name}
	}

	check := CheckSnapshotFunc(s.checkVersionRange)
	for i := len(s.middlewares) - 1; i >= 0; i-- {
		if s.middlewares[i].CheckSnapshot != nil {
			check = s.middlewares[i].CheckSnapshot(check)
		}
	}
	versionRange, err := check(ctx, aggregateID)
	if err != nil {
		return err
	}

	if versionRange.IsEmpty() {
		return nil
	}
	totalVersions := versionRange.End().ToInt64() - versionRange.Start().ToInt64()
	if totalVersions < int64(threshold.Value) {
		return nil
	}

	take := TakeSnapshotFunc(func(ctx context.Context, aggregateID golphin.AggregateID) error {
		return threshold.takeSnapshot(ctx, s.snapshotStoreRegistry, aggregateID)
	})
	for i := len(s.middlewares) - 1; i >= 0; i-- {
		if s.middlewares[i].TakeSnapshot != nil {
			take = s.middlewares[i].TakeSnapshot(take)
		}
	}
	return take(ctx, aggregateID)
}

// checkVersionRange computes the inclusive version range since the latest
// snapshot: [latestSnapshotVersion, latestEventStreamVersion].
func (s *Snapshotter) checkVersionRange(ctx context.Context, aggregateID golphin.AggregateID) (golphin.VersionRange, error) {
	snapshotVersion, err := snapshotstore.RegistryFindLatestVersion(ctx, s.snapshotStoreRegistry, aggregateID)
	if err != nil {
		return golphin.VersionRange{}, err
	}
	streamVersion, err := eventstore.RegistryFindLatestVersion(ctx, s.eventStoreRegistry, aggregateID)
	if err != nil {
		return golphin.VersionRange{}, err
	}
	return golphin.NewVersionRange(snapshotVersion, streamVersion), nil
}
