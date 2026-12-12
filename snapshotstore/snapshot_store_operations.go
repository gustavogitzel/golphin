package snapshotstore

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// FindLatestVersion returns the latest snapshot version of the aggregate.
func FindLatestVersion(ctx context.Context, s *SnapshotStore, aggregateID golphin.AggregateID) (golphin.Version, error) {
	execution := FindLatestFunc(func(ctx context.Context, id SnapshotStoreID, aggregateID golphin.AggregateID) (golphin.Version, error) {
		return s.findLatestVersionRaw(ctx, aggregateID)
	})
	for i := len(s.middlewares) - 1; i >= 0; i-- {
		if s.middlewares[i].FindLatestVersion != nil {
			execution = s.middlewares[i].FindLatestVersion(execution)
		}
	}
	return execution(ctx, s.id, aggregateID)
}

// SaveSnapshot serializes and persists the snapshot.
func SaveSnapshot[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ctx context.Context, s *SnapshotStore, snapshot golphin.AggregateSnapshot[ID, A]) error {
	metadata, err := s.aggregateRegistry.FindByAggregateID(snapshot.Root.ID())
	if err != nil {
		return err
	}
	key, err := metadata.KeyOf(snapshot.Root.ID())
	if err != nil {
		return err
	}
	data, err := s.serializer.Serialize(ctx, snapshot.Root)
	if err != nil {
		return SnapshotStoreSerializerError{SnapshotID: key, Cause: err}
	}
	raw := RawAggregateSnapshot{
		SnapshotID: key,
		Version:    snapshot.Version,
		Schema:     data.SchemaKey().String(),
		Data:       data.Data,
		TakenOn:    snapshot.TakenOn,
	}
	execution := SaveFunc(func(ctx context.Context, id SnapshotStoreID, aggregateID golphin.AggregateID, raw RawAggregateSnapshot) error {
		return s.saveRaw(ctx, aggregateID, raw, metadata, key)
	})
	for i := len(s.middlewares) - 1; i >= 0; i-- {
		if s.middlewares[i].SaveSnapshot != nil {
			execution = s.middlewares[i].SaveSnapshot(execution)
		}
	}
	return execution(ctx, s.id, snapshot.Root.ID(), raw)
}

// FindSnapshot returns the snapshot at the given version, or nil when absent.
func FindSnapshot[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ctx context.Context, s *SnapshotStore, aggregateID ID, version golphin.Version) (*golphin.AggregateSnapshot[ID, A], error) {
	return findSnapshot[ID, A](ctx, s, aggregateID,
		func(ctx context.Context, key golphin.AggregateKey) (*RawAggregateSnapshot, error) {
			return s.repository.ReadSnapshot(ctx, key, version)
		},
		func(d SnapshotStoreMiddleware) FindMiddleware { return d.FindSnapshot },
	)
}

// FindLatestSnapshot returns the highest-version snapshot, or nil when absent.
func FindLatestSnapshot[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ctx context.Context, s *SnapshotStore, aggregateID ID) (*golphin.AggregateSnapshot[ID, A], error) {
	return findSnapshot[ID, A](ctx, s, aggregateID,
		func(ctx context.Context, key golphin.AggregateKey) (*RawAggregateSnapshot, error) {
			return s.repository.ReadLatestSnapshot(ctx, key)
		},
		func(d SnapshotStoreMiddleware) FindMiddleware { return d.FindSnapshot },
	)
}

// FindLatestSnapshotAfterVersion returns the highest-version snapshot after the
// given version, or nil when absent.
func FindLatestSnapshotAfterVersion[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ctx context.Context, s *SnapshotStore, aggregateID ID, version golphin.Version) (*golphin.AggregateSnapshot[ID, A], error) {
	return findSnapshot[ID, A](ctx, s, aggregateID,
		func(ctx context.Context, key golphin.AggregateKey) (*RawAggregateSnapshot, error) {
			return s.repository.ReadLatestSnapshotAfterVersion(ctx, key, version)
		},
		func(d SnapshotStoreMiddleware) FindMiddleware { return d.FindSnapshot },
	)
}

// FindLatestSnapshotUpToVersion returns the highest-version snapshot up to the
// given version, or nil when absent.
func FindLatestSnapshotUpToVersion[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ctx context.Context, s *SnapshotStore, aggregateID ID, version golphin.Version) (*golphin.AggregateSnapshot[ID, A], error) {
	return findSnapshot[ID, A](ctx, s, aggregateID,
		func(ctx context.Context, key golphin.AggregateKey) (*RawAggregateSnapshot, error) {
			return s.repository.ReadLatestSnapshotUpToVersion(ctx, key, version)
		},
		func(d SnapshotStoreMiddleware) FindMiddleware { return d.FindSnapshot },
	)
}

// DeleteSnapshots removes all snapshots of the aggregate.
func DeleteSnapshots(ctx context.Context, s *SnapshotStore, aggregateID golphin.AggregateID) error {
	return removeSnapshot(ctx, s, aggregateID, nil,
		func(ctx context.Context, key golphin.AggregateKey) error {
			return s.repository.RemoveSnapshots(ctx, key)
		},
		func(d SnapshotStoreMiddleware) RemoveMiddleware { return d.RemoveSnapshot },
	)
}

// DeleteSnapshot removes the snapshot at the given version.
func DeleteSnapshot(ctx context.Context, s *SnapshotStore, aggregateID golphin.AggregateID, version golphin.Version) error {
	return removeSnapshot(ctx, s, aggregateID, &version,
		func(ctx context.Context, key golphin.AggregateKey) error {
			return s.repository.RemoveSnapshot(ctx, key, version)
		},
		func(d SnapshotStoreMiddleware) RemoveMiddleware { return d.RemoveSnapshot },
	)
}

func findSnapshot[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](
	ctx context.Context,
	s *SnapshotStore,
	aggregateID ID,
	read func(ctx context.Context, key golphin.AggregateKey) (*RawAggregateSnapshot, error),
	mwSelector func(SnapshotStoreMiddleware) FindMiddleware,
) (*golphin.AggregateSnapshot[ID, A], error) {
	execution := FindFunc(func(ctx context.Context, id SnapshotStoreID, aggregateID golphin.AggregateID) (*RawAggregateSnapshot, error) {
		return s.readRaw(ctx, aggregateID, read)
	})
	for i := len(s.middlewares) - 1; i >= 0; i-- {
		if mw := mwSelector(s.middlewares[i]); mw != nil {
			execution = mw(execution)
		}
	}
	raw, err := execution(ctx, s.id, aggregateID)
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, nil
	}
	root, err := deserializeRoot[ID, A](ctx, s, raw)
	if err != nil {
		return nil, err
	}
	return &golphin.AggregateSnapshot[ID, A]{Root: root, Version: raw.Version, TakenOn: raw.TakenOn}, nil
}

func removeSnapshot(
	ctx context.Context,
	s *SnapshotStore,
	aggregateID golphin.AggregateID,
	version *golphin.Version,
	remove func(ctx context.Context, key golphin.AggregateKey) error,
	mwSelector func(SnapshotStoreMiddleware) RemoveMiddleware,
) error {
	execution := RemoveFunc(func(ctx context.Context, id SnapshotStoreID, aggregateID golphin.AggregateID, version *golphin.Version) error {
		return s.removeRaw(ctx, aggregateID, version, remove)
	})
	for i := len(s.middlewares) - 1; i >= 0; i-- {
		if mw := mwSelector(s.middlewares[i]); mw != nil {
			execution = mw(execution)
		}
	}
	return execution(ctx, s.id, aggregateID, version)
}
