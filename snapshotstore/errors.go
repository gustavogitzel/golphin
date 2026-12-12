package snapshotstore

import (
	"errors"
	"fmt"

	"github.com/gustavogitzel/golphin"
)

// SnapshotStoreMismatchError occurs when no snapshot store supports a given
// aggregate.
type SnapshotStoreMismatchError struct {
	AggregateKey golphin.AggregateKey
}

func (e SnapshotStoreMismatchError) Error() string {
	return fmt.Sprintf("no matching snapshot store found for '%s'", e.AggregateKey)
}

// SnapshotStoreNotFoundError occurs when looking up an unregistered snapshot
// store id.
type SnapshotStoreNotFoundError struct {
	ID SnapshotStoreID
}

func (e SnapshotStoreNotFoundError) Error() string {
	return fmt.Sprintf("no snapshot store found for id '%s'", e.ID)
}

// SnapshotStoreUnsupportedAggregateError occurs when a snapshot store does not
// support a given aggregate.
type SnapshotStoreUnsupportedAggregateError struct {
	ID            SnapshotStoreID
	AggregateName string
}

func (e SnapshotStoreUnsupportedAggregateError) Error() string {
	return fmt.Sprintf("snapshot store %s does not support aggregate '%s'", e.ID, e.AggregateName)
}

// SnapshotStoreWriteAccessControlError occurs when a snapshot cannot be written.
type SnapshotStoreWriteAccessControlError struct {
	ID           SnapshotStoreID
	AggregateKey golphin.AggregateKey
	Policy       SnapshotStoreWriteAccessPolicy
}

func (e SnapshotStoreWriteAccessControlError) Error() string {
	return fmt.Sprintf("snapshot %s cannot be written because the snapshot store %s has write access control configured as %s", e.AggregateKey, e.ID, e.Policy)
}

// SnapshotStoreReadAccessControlError occurs when a snapshot cannot be read.
type SnapshotStoreReadAccessControlError struct {
	ID           SnapshotStoreID
	AggregateKey golphin.AggregateKey
	Policy       SnapshotStoreReadAccessPolicy
}

func (e SnapshotStoreReadAccessControlError) Error() string {
	return fmt.Sprintf("snapshot %s cannot be read because the snapshot store %s has read access control configured as %s", e.AggregateKey, e.ID, e.Policy)
}

// UnsupportedSnapshotPersistenceModeError occurs when an adapter does not
// support a given persistence mode.
type UnsupportedSnapshotPersistenceModeError struct {
	Mode    SnapshotPersistenceMode
	Adapter string
}

func (e UnsupportedSnapshotPersistenceModeError) Error() string {
	return fmt.Sprintf("snapshot persistence mode %s is not supported by %s", e.Mode, e.Adapter)
}

// SnapshotStoreOptimisticConcurrencyError is returned by a SnapshotRepository
// when saving a snapshot whose version has moved concurrently.
type SnapshotStoreOptimisticConcurrencyError struct {
	SnapshotID     golphin.AggregateKey
	CurrentVersion golphin.Version
	Cause          error
}

func (e SnapshotStoreOptimisticConcurrencyError) Error() string {
	return fmt.Sprintf("concurrent modification error when saving snapshot %s. current version: %d", e.SnapshotID, e.CurrentVersion)
}

func (e SnapshotStoreOptimisticConcurrencyError) Unwrap() error { return e.Cause }

// SnapshotStoreConcurrencyError is the public concurrency error mapped from a
// SnapshotStoreOptimisticConcurrencyError by the store.
type SnapshotStoreConcurrencyError struct {
	ID              SnapshotStoreID
	AggregateKey    golphin.AggregateKey
	ExpectedVersion golphin.Version
	CurrentVersion  golphin.Version
	Cause           error
}

func (e SnapshotStoreConcurrencyError) Error() string {
	return fmt.Sprintf("concurrent modification error when saving snapshot %s using snapshot store %s, expected version: %d, actual: %d",
		e.AggregateKey, e.ID, e.ExpectedVersion, e.CurrentVersion)
}

// Unwrap exposes both the optimistic-concurrency cause and the core
// golphin.ErrConcurrencyConflict sentinel, so callers can match either with
// errors.Is/errors.As without importing the storage package.
func (e SnapshotStoreConcurrencyError) Unwrap() []error {
	return []error{e.Cause, golphin.ErrConcurrencyConflict}
}

// SnapshotStoreSerializerError wraps a serialization failure.
type SnapshotStoreSerializerError struct {
	SnapshotID golphin.AggregateKey
	Cause      error
}

func (e SnapshotStoreSerializerError) Error() string {
	return fmt.Sprintf("failed to serialize snapshot %s", e.SnapshotID)
}

func (e SnapshotStoreSerializerError) Unwrap() error { return e.Cause }

// SnapshotStoreDeserializerError wraps a deserialization failure.
type SnapshotStoreDeserializerError struct {
	SnapshotID golphin.AggregateKey
	Schema     string
	Cause      error
}

func (e SnapshotStoreDeserializerError) Error() string {
	return fmt.Sprintf("failed to deserialize snapshot %s with schema %s", e.SnapshotID, e.Schema)
}

func (e SnapshotStoreDeserializerError) Unwrap() error { return e.Cause }

// Configuration errors (returned by the constructors; not runtime errors).
var (
	ErrSnapshotStoreIDRequired    = errors.New("id must be configured")
	ErrRepositoryRequired         = errors.New("repository must be configured")
	ErrSerializerRequired         = errors.New("serializer must be configured")
	ErrDeserializerRequired       = errors.New("deserializer must be configured")
	ErrAggregateRegistryRequired  = errors.New("aggregateRegistry must be configured")
	ErrNoSupportedAggregates      = errors.New("at least one aggregate must be supported")
	ErrSnapshotStoreRegistryEmpty = errors.New("snapshotStoreRegistry cannot be empty")
)
