package eventstore

import (
	"errors"
	"fmt"

	"github.com/gustavogitzel/golphin"
)

// EventStoreMismatchError occurs when no event store supports a given stream.
type EventStoreMismatchError struct {
	StreamID golphin.AggregateKey
}

func (e EventStoreMismatchError) Error() string {
	return fmt.Sprintf("no matching event store found for '%s'", e.StreamID)
}

// EventStoreNotFoundError occurs when looking up an unregistered event store id.
type EventStoreNotFoundError struct {
	ID EventStoreID
}

func (e EventStoreNotFoundError) Error() string {
	return fmt.Sprintf("no event store found for id '%s'", e.ID)
}

// EventStoreUnsupportedAggregateError occurs when an event store does not
// support a given aggregate.
type EventStoreUnsupportedAggregateError struct {
	ID            EventStoreID
	AggregateName string
}

func (e EventStoreUnsupportedAggregateError) Error() string {
	return fmt.Sprintf("event store %s does not support aggregate '%s'", e.ID, e.AggregateName)
}

// EventStoreWriteAccessControlError occurs when a stream cannot be written.
type EventStoreWriteAccessControlError struct {
	ID       EventStoreID
	StreamID golphin.AggregateKey
	Policy   EventStoreWriteAccessPolicy
}

func (e EventStoreWriteAccessControlError) Error() string {
	return fmt.Sprintf("event stream %s cannot be written because the event store %s has write access control configured as %s", e.StreamID, e.ID, e.Policy)
}

// EventStoreReadAccessControlError occurs when a stream cannot be read.
type EventStoreReadAccessControlError struct {
	ID       EventStoreID
	StreamID golphin.AggregateKey
	Policy   EventStoreReadAccessPolicy
}

func (e EventStoreReadAccessControlError) Error() string {
	return fmt.Sprintf("event stream %s cannot be read because the event store %s has read access control configured as %s", e.StreamID, e.ID, e.Policy)
}

// EventStoreMaxEventStreamSizeExceededError occurs when a stream has reached
// its maximum allowed size (in versions).
type EventStoreMaxEventStreamSizeExceededError struct {
	ID                 EventStoreID
	StreamID           golphin.AggregateKey
	Version            golphin.Version
	MaxEventStreamSize int64
}

func (e EventStoreMaxEventStreamSizeExceededError) Error() string {
	return fmt.Sprintf("event stream %s with version %d cannot be appended as it has reached the maximum allowed size of %d configured for the event store %s",
		e.StreamID, e.Version, e.MaxEventStreamSize, e.ID)
}

// EventStoreMaxEventStreamVersionSizeExceededError occurs when a stream version
// carries more events than allowed.
type EventStoreMaxEventStreamVersionSizeExceededError struct {
	ID                        EventStoreID
	StreamID                  golphin.AggregateKey
	Version                   golphin.Version
	EventStreamVersionSize    int
	MaxEventStreamVersionSize int
}

func (e EventStoreMaxEventStreamVersionSizeExceededError) Error() string {
	return fmt.Sprintf("event stream %s with version %d cannot be appended because it contains %d events, exceeding the maximum allowed size of %d configured for the event store %s",
		e.StreamID, e.Version, e.EventStreamVersionSize, e.MaxEventStreamVersionSize, e.ID)
}

// EventStoreMaxEventStreamVersionSizeInBytesExceededError occurs when a stream
// version exceeds the maximum allowed size in bytes.
type EventStoreMaxEventStreamVersionSizeInBytesExceededError struct {
	ID                               EventStoreID
	StreamID                         golphin.AggregateKey
	Version                          golphin.Version
	EventStreamVersionSizeInBytes    int
	MaxEventStreamVersionSizeInBytes int
}

func (e EventStoreMaxEventStreamVersionSizeInBytesExceededError) Error() string {
	return fmt.Sprintf("event stream %s with version %d cannot be appended because it contains %d bytes, exceeding the maximum allowed size of %d configured for the event store %s",
		e.StreamID, e.Version, e.EventStreamVersionSizeInBytes, e.MaxEventStreamVersionSizeInBytes, e.ID)
}

// EventStoreOptimisticConcurrencyError is returned by an EventStreamRepository
// when appending to a stream whose version has moved concurrently.
type EventStoreOptimisticConcurrencyError struct {
	StreamID       golphin.AggregateKey
	CurrentVersion golphin.Version
	Cause          error
}

func (e EventStoreOptimisticConcurrencyError) Error() string {
	return fmt.Sprintf("concurrent modification error when appending events to stream %s. current version: %d", e.StreamID, e.CurrentVersion)
}

func (e EventStoreOptimisticConcurrencyError) Unwrap() error { return e.Cause }

// EventStoreConcurrencyError is the public concurrency error mapped from an
// EventStoreOptimisticConcurrencyError by the store.
type EventStoreConcurrencyError struct {
	ID              EventStoreID
	StreamID        golphin.AggregateKey
	ExpectedVersion golphin.Version
	CurrentVersion  golphin.Version
	Cause           error
}

func (e EventStoreConcurrencyError) Error() string {
	return fmt.Sprintf("concurrent modification error when appending events to stream %s using event store %s, expected version: %d, actual: %d",
		e.StreamID, e.ID, e.ExpectedVersion, e.CurrentVersion)
}

// Unwrap exposes both the optimistic-concurrency cause and the core
// golphin.ErrConcurrencyConflict sentinel, so callers can match either with
// errors.Is/errors.As without importing the storage package.
func (e EventStoreConcurrencyError) Unwrap() []error {
	return []error{e.Cause, golphin.ErrConcurrencyConflict}
}

// EventStoreSerializerError wraps a serialization failure.
type EventStoreSerializerError struct {
	StreamID golphin.AggregateKey
	Cause    error
}

func (e EventStoreSerializerError) Error() string {
	return fmt.Sprintf("failed to serialize event stream %s", e.StreamID)
}

func (e EventStoreSerializerError) Unwrap() error { return e.Cause }

// EventStoreDeserializerError wraps a deserialization failure.
type EventStoreDeserializerError struct {
	StreamID golphin.AggregateKey
	Schema   string
	Cause    error
}

func (e EventStoreDeserializerError) Error() string {
	return fmt.Sprintf("failed to deserialize event stream %s with schema %s", e.StreamID, e.Schema)
}

func (e EventStoreDeserializerError) Unwrap() error { return e.Cause }

// Configuration errors (returned by the constructors; not runtime errors).
var (
	ErrEventStoreIDRequired      = errors.New("id must be configured")
	ErrRepositoryRequired        = errors.New("repository must be configured")
	ErrSerializerRequired        = errors.New("serializer must be configured")
	ErrDeserializerRequired      = errors.New("deserializer must be configured")
	ErrAggregateRegistryRequired = errors.New("aggregateRegistry must be configured")
	ErrNoSupportedAggregates     = errors.New("at least one aggregate must be supported")
	ErrEventStoreRegistryEmpty   = errors.New("eventStoreRegistry cannot be empty")
)
