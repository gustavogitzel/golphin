package eventsourcing

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/snapshotstore"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel/attribute"
)

// EventSourcedRepository loads event-sourced aggregates from an event store,
// optionally seeded by a snapshot store. The aggregate derives state via its own
// Mutate method, replayed from the Zero factory (the empty root that the first
// event mutates into the initial state).
type EventSourcedRepository[ID golphin.AggregateID, E golphin.Event, A EventSourcedAggregate[ID, E, A]] struct {
	EventStoreRepository    *eventstore.EventStoreRegistry
	SnapshotStoreRepository *snapshotstore.SnapshotStoreRegistry
	// Zero is the aggregate factory: it returns the empty root that the first
	// event mutates into the initial state. Go has no static constructors, so
	// this is a plain function value supplied by the application (e.g.
	// `func() Order { return Order{} }`). It MUST return a fresh, zero-value root
	// on every call — never a shared instance — because the repository replays
	// events onto it independently per load.
	Zero func() A
}

// NewEventSourcedRepository builds a validated repository. EventStoreRepository
// and Zero are required; SnapshotStoreRepository is optional (nil disables
// snapshots).
func NewEventSourcedRepository[ID golphin.AggregateID, E golphin.Event, A EventSourcedAggregate[ID, E, A]](
	eventStoreRepository *eventstore.EventStoreRegistry,
	snapshotStoreRepository *snapshotstore.SnapshotStoreRegistry,
	zero func() A,
) (*EventSourcedRepository[ID, E, A], error) {
	if eventStoreRepository == nil {
		return nil, ErrEventStoreRepositoryRequired
	}
	if zero == nil {
		return nil, ErrZeroRequired
	}
	return &EventSourcedRepository[ID, E, A]{
		EventStoreRepository:    eventStoreRepository,
		SnapshotStoreRepository: snapshotStoreRepository,
		Zero:                    zero,
	}, nil
}

// Load loads the aggregate at its latest version. Returns
// (nil, golphin.ErrAggregateNotFound) when it does not exist.
func (r *EventSourcedRepository[ID, E, A]) Load(ctx context.Context, id ID) (*EventSourcedInstance[ID, E, A], error) {
	snapshot, err := r.findLatestSnapshot(ctx, id)
	if err != nil {
		return nil, err
	}

	var stream golphin.EventStream[ID, E]
	if snapshot != nil && snapshot.Version > golphin.StartVersion {
		stream, err = eventstore.RegistryLoadEventStreamAfterVersion[ID, E](ctx, r.EventStoreRepository, id, snapshot.Version-1)
	} else {
		stream, err = eventstore.RegistryLoadEventStream[ID, E](ctx, r.EventStoreRepository, id)
	}
	if err != nil {
		return nil, err
	}

	if snapshot != nil {
		instance := NewEventSourcedInstance(snapshot.Root, snapshot.Version)
		replayed := instance.Replay(ctx, stream.Remove(snapshot.Version))
		return &replayed, nil
	}
	return r.createAggregateAndReplayEvents(ctx, stream)
}

// LoadVersion loads the aggregate at a specific version. Returns
// (nil, golphin.ErrAggregateNotFound) when the version does not exist.
func (r *EventSourcedRepository[ID, E, A]) LoadVersion(ctx context.Context, id ID, version golphin.Version) (*EventSourcedInstance[ID, E, A], error) {
	if version <= golphin.MinVersion {
		return nil, golphin.ErrAggregateNotFound
	}

	snapshot, err := r.findLatestSnapshotUpToVersion(ctx, id, version)
	if err != nil {
		return nil, err
	}

	if snapshot != nil && snapshot.Version == version {
		instance := NewEventSourcedInstance(snapshot.Root, snapshot.Version)
		return &instance, nil
	}

	if snapshot != nil {
		stream, err := eventstore.RegistryLoadEventStreamRange[ID, E](ctx, r.EventStoreRepository, id, golphin.NewVersionRange(snapshot.Version+1, version))
		if err != nil {
			return nil, err
		}
		instance := NewEventSourcedInstance(snapshot.Root, snapshot.Version).Replay(ctx, stream)
		if instance.Version == version {
			return &instance, nil
		}
		return nil, golphin.ErrAggregateNotFound
	}

	stream, err := eventstore.RegistryLoadEventStreamUpToVersion[ID, E](ctx, r.EventStoreRepository, id, version)
	if err != nil {
		return nil, err
	}
	instance, err := r.createAggregateAndReplayEvents(ctx, stream)
	if err != nil {
		return nil, err
	}
	if instance != nil && instance.Version == version {
		return instance, nil
	}
	return nil, golphin.ErrAggregateNotFound
}

func (r *EventSourcedRepository[ID, E, A]) createAggregateAndReplayEvents(ctx context.Context, stream golphin.EventStream[ID, E]) (*EventSourcedInstance[ID, E, A], error) {
	versions := stream.Versions()
	if len(versions) == 0 {
		return nil, golphin.ErrAggregateNotFound
	}

	ctx, span := tracing.StartSpan(ctx, "aggregate.replay",
		attribute.String("aggregate_id", stream.AggregateID().String()),
		attribute.Int("events", stream.TotalEvents()),
	)
	defer span.End()

	root := r.Zero()
	for _, esv := range versions {
		root = ReplayEvents(root, esv.Events)
	}
	instance := NewEventSourcedInstance(root, versions[len(versions)-1].Version)
	instance.LoadedEventStream = stream
	return &instance, nil
}

func (r *EventSourcedRepository[ID, E, A]) findLatestSnapshot(ctx context.Context, id ID) (*golphin.AggregateSnapshot[ID, A], error) {
	if r.SnapshotStoreRepository == nil {
		return nil, nil
	}
	return snapshotstore.RegistryFindLatestSnapshot[ID, A](ctx, r.SnapshotStoreRepository, id)
}

func (r *EventSourcedRepository[ID, E, A]) findLatestSnapshotUpToVersion(ctx context.Context, id ID, version golphin.Version) (*golphin.AggregateSnapshot[ID, A], error) {
	if r.SnapshotStoreRepository == nil {
		return nil, nil
	}
	return snapshotstore.RegistryFindLatestSnapshotUpToVersion[ID, A](ctx, r.SnapshotStoreRepository, id, version)
}
