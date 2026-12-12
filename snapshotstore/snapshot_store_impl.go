package snapshotstore

import (
	"context"
	"errors"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/serialization"
)

func (s *SnapshotStore) checkAggregate(metadata golphin.AggregateMetadata) error {
	if _, ok := s.supportedAggregates[metadata.Name]; !ok {
		return SnapshotStoreUnsupportedAggregateError{ID: s.id, AggregateName: metadata.Name}
	}
	return nil
}

func (s *SnapshotStore) checkWriteAccessControl(key golphin.AggregateKey) error {
	if s.accessControl.Write.Policy == SnapshotStoreWriteAccessPolicyNever &&
		s.accessControl.Read.Rewrite.Policy == SnapshotStoreRewriteAccessPolicyNever {
		return SnapshotStoreWriteAccessControlError{
			ID:           s.id,
			AggregateKey: key,
			Policy:       s.accessControl.Write.Policy,
		}
	}
	return nil
}

func (s *SnapshotStore) checkReadAccessControl(key golphin.AggregateKey) error {
	if s.accessControl.Read.Policy == SnapshotStoreReadAccessPolicyNever {
		return SnapshotStoreReadAccessControlError{
			ID:           s.id,
			AggregateKey: key,
			Policy:       s.accessControl.Read.Policy,
		}
	}
	return nil
}

// saveRaw validates and persists an already-serialized raw snapshot, mapping
// optimistic concurrency errors to the public concurrency error.
func (s *SnapshotStore) saveRaw(ctx context.Context, aggregateID golphin.AggregateID, raw RawAggregateSnapshot, metadata golphin.AggregateMetadata, key golphin.AggregateKey) error {
	if err := s.checkAggregate(metadata); err != nil {
		return err
	}
	if err := s.checkWriteAccessControl(key); err != nil {
		return err
	}
	if raw.Version <= golphin.MinVersion {
		return golphin.InvalidVersionError{Version: int64(raw.Version)}
	}
	if err := s.repository.SaveSnapshot(ctx, raw); err != nil {
		var oc SnapshotStoreOptimisticConcurrencyError
		if errors.As(err, &oc) {
			return SnapshotStoreConcurrencyError{
				ID:              s.id,
				AggregateKey:    key,
				ExpectedVersion: raw.Version - 1,
				CurrentVersion:  oc.CurrentVersion,
				Cause:           oc,
			}
		}
		return err
	}
	return nil
}

// readRaw resolves the aggregate, checks read access, and reads a raw snapshot
// through the provided read function.
func (s *SnapshotStore) readRaw(ctx context.Context, aggregateID golphin.AggregateID, read func(ctx context.Context, key golphin.AggregateKey) (*RawAggregateSnapshot, error)) (*RawAggregateSnapshot, error) {
	metadata, err := s.aggregateRegistry.FindByAggregateID(aggregateID)
	if err != nil {
		return nil, err
	}
	key, err := metadata.KeyOf(aggregateID)
	if err != nil {
		return nil, err
	}
	if err := s.checkAggregate(metadata); err != nil {
		return nil, err
	}
	if err := s.checkReadAccessControl(key); err != nil {
		return nil, err
	}
	return read(ctx, key)
}

// removeRaw resolves the aggregate, checks write access, and removes snapshots
// through the provided remove function.
func (s *SnapshotStore) removeRaw(ctx context.Context, aggregateID golphin.AggregateID, version *golphin.Version, remove func(ctx context.Context, key golphin.AggregateKey) error) error {
	metadata, err := s.aggregateRegistry.FindByAggregateID(aggregateID)
	if err != nil {
		return err
	}
	key, err := metadata.KeyOf(aggregateID)
	if err != nil {
		return err
	}
	if err := s.checkAggregate(metadata); err != nil {
		return err
	}
	if err := s.checkWriteAccessControl(key); err != nil {
		return err
	}
	if version != nil && *version <= golphin.MinVersion {
		return golphin.InvalidVersionError{Version: int64(*version)}
	}
	return remove(ctx, key)
}

// findLatestVersionRaw resolves the aggregate, checks read access and reads the
// latest snapshot version.
func (s *SnapshotStore) findLatestVersionRaw(ctx context.Context, aggregateID golphin.AggregateID) (golphin.Version, error) {
	metadata, err := s.aggregateRegistry.FindByAggregateID(aggregateID)
	if err != nil {
		return 0, err
	}
	key, err := metadata.KeyOf(aggregateID)
	if err != nil {
		return 0, err
	}
	if err := s.checkAggregate(metadata); err != nil {
		return 0, err
	}
	if err := s.checkReadAccessControl(key); err != nil {
		return 0, err
	}
	return s.repository.ReadLatestVersion(ctx, key)
}

// deserializeRoot rebuilds the concrete aggregate root from a raw snapshot.
func deserializeRoot[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ctx context.Context, s *SnapshotStore, raw *RawAggregateSnapshot) (A, error) {
	var zero A
	key, err := serialization.ParseSchemaKey(raw.Schema)
	if err != nil {
		return zero, SnapshotStoreDeserializerError{SnapshotID: raw.SnapshotID, Schema: raw.Schema, Cause: err}
	}
	data := serialization.SerializedData{
		Data:          raw.Data,
		Encoding:      key.Encoding,
		Provider:      key.Provider,
		SchemaType:    key.SchemaType,
		SchemaVersion: key.SchemaVersion,
	}
	var root A
	if err := s.deserializer.Deserialize(ctx, data, &root); err != nil {
		return zero, SnapshotStoreDeserializerError{SnapshotID: raw.SnapshotID, Schema: raw.Schema, Cause: err}
	}
	return root, nil
}
