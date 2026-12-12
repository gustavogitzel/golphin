package eventstore

import (
	"context"
	"errors"

	"github.com/gustavogitzel/golphin"
)

func (s *EventStore) checkAggregate(metadata golphin.AggregateMetadata) error {
	if _, ok := s.supportedAggregates[metadata.Name]; !ok {
		return EventStoreUnsupportedAggregateError{ID: s.id, AggregateName: metadata.Name}
	}
	return nil
}

func (s *EventStore) checkWriteAccessControl(key golphin.AggregateKey) error {
	if s.accessControl.Write.Policy == EventStoreWriteAccessPolicyNever &&
		s.accessControl.Read.Rewrite.Policy == EventStoreRewriteAccessPolicyNever {
		return EventStoreWriteAccessControlError{
			ID:       s.id,
			StreamID: key,
			Policy:   s.accessControl.Write.Policy,
		}
	}
	return nil
}

func (s *EventStore) checkReadAccessControl(key golphin.AggregateKey) error {
	if s.accessControl.Read.Policy == EventStoreReadAccessPolicyNever {
		return EventStoreReadAccessControlError{
			ID:       s.id,
			StreamID: key,
			Policy:   s.accessControl.Read.Policy,
		}
	}
	return nil
}

func checkVersion(version golphin.Version) error {
	if version <= golphin.MinVersion {
		return golphin.InvalidVersionError{Version: int64(version)}
	}
	return nil
}

func (s *EventStore) checkSize(raw RawEventStreamVersion) error {
	c := s.accessControl.Write.Constraints
	if raw.Version.ToInt64() > c.MaxEventStreamSize {
		return EventStoreMaxEventStreamSizeExceededError{
			ID:                 s.id,
			StreamID:           raw.StreamID,
			Version:            raw.Version,
			MaxEventStreamSize: c.MaxEventStreamSize,
		}
	}
	if int64(raw.TotalEvents) > int64(c.MaxEventStreamVersionSize) {
		return EventStoreMaxEventStreamVersionSizeExceededError{
			ID:                        s.id,
			StreamID:                  raw.StreamID,
			Version:                   raw.Version,
			EventStreamVersionSize:    raw.TotalEvents,
			MaxEventStreamVersionSize: c.MaxEventStreamVersionSize,
		}
	}
	if len(raw.Data) > c.MaxEventStreamVersionSizeInBytes {
		return EventStoreMaxEventStreamVersionSizeInBytesExceededError{
			ID:                               s.id,
			StreamID:                         raw.StreamID,
			Version:                          raw.Version,
			EventStreamVersionSizeInBytes:    len(raw.Data),
			MaxEventStreamVersionSizeInBytes: c.MaxEventStreamVersionSizeInBytes,
		}
	}
	return nil
}

// appendRaw validates and persists an already-serialized raw stream version,
// mapping optimistic concurrency errors to the public concurrency error.
func (s *EventStore) appendRaw(ctx context.Context, aggregateID golphin.AggregateID, raw RawEventStreamVersion, metadata golphin.AggregateMetadata, key golphin.AggregateKey) error {
	if err := s.checkAggregate(metadata); err != nil {
		return err
	}
	if err := s.checkWriteAccessControl(key); err != nil {
		return err
	}
	if err := checkVersion(raw.Version); err != nil {
		return err
	}
	if err := s.checkSize(raw); err != nil {
		return err
	}
	if err := s.repository.AppendToStream(ctx, raw); err != nil {
		var oc EventStoreOptimisticConcurrencyError
		if errors.As(err, &oc) {
			return EventStoreConcurrencyError{
				ID:              s.id,
				StreamID:        key,
				ExpectedVersion: raw.Version - 1,
				CurrentVersion:  oc.CurrentVersion,
				Cause:           oc,
			}
		}
		return err
	}
	return nil
}

// readRaw resolves the aggregate, checks read access, and reads raw stream
// versions through the provided read function.
func (s *EventStore) readRaw(ctx context.Context, aggregateID golphin.AggregateID, read func(ctx context.Context, key golphin.AggregateKey) ([]RawEventStreamVersion, error)) ([]RawEventStreamVersion, error) {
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

// findLatestVersionRaw resolves the aggregate, checks read access and reads the
// latest version.
func (s *EventStore) findLatestVersionRaw(ctx context.Context, aggregateID golphin.AggregateID) (golphin.Version, error) {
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
