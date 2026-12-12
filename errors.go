package golphin

import (
	"errors"
	"fmt"
)

// Sentinel errors (compatible with errors.Is).
var (
	// ErrAggregateIDMismatch occurs when combining streams of different aggregates.
	ErrAggregateIDMismatch = errors.New("event stream versions belong to different aggregates")
	// ErrEmptyRegistry occurs when building a registry with no aggregates.
	ErrEmptyRegistry = errors.New("aggregate registry cannot be empty")
	// ErrAggregateNotFound occurs when loading an aggregate that does not exist.
	ErrAggregateNotFound = errors.New("aggregate not found")
	// ErrConcurrencyConflict marks an optimistic-concurrency conflict raised by
	// an event store or snapshot store. Store-specific concurrency errors unwrap
	// to this sentinel so the core (eventsourcing) can retry without importing a
	// storage package.
	ErrConcurrencyConflict = errors.New("concurrency conflict")
)

// InvalidVersionError represents an invalid (negative) version.
type InvalidVersionError struct {
	Version int64
}

func (e InvalidVersionError) Error() string {
	return fmt.Sprintf("invalid version: %d (cannot be negative)", e.Version)
}

// InvalidAggregateKeyError represents a malformed AggregateKey.
type InvalidAggregateKeyError struct {
	Key string
}

func (e InvalidAggregateKeyError) Error() string {
	return fmt.Sprintf("invalid aggregate key: %q", e.Key)
}

// AggregateMetadataNotFoundError occurs when looking up an unregistered aggregate.
type AggregateMetadataNotFoundError struct {
	Name string
}

func (e AggregateMetadataNotFoundError) Error() string {
	return fmt.Sprintf("aggregate metadata not found for %q", e.Name)
}

// AggregateIDTypeMismatchError occurs when an AggregateID's concrete type does
// not match the type registered for the aggregate metadata name.
type AggregateIDTypeMismatchError struct {
	IDType string
	Name   string
}

func (e AggregateIDTypeMismatchError) Error() string {
	return fmt.Sprintf("aggregate id type %q does not match metadata name %q", e.IDType, e.Name)
}

// InvalidNameError represents an aggregate name outside the allowed pattern.
type InvalidNameError struct {
	Name string
}

func (e InvalidNameError) Error() string {
	return fmt.Sprintf("aggregate metadata name %q must match [a-z0-9_]+", e.Name)
}

// DuplicateNameError represents a duplicate aggregate name.
type DuplicateNameError struct {
	Name string
}

func (e DuplicateNameError) Error() string {
	return fmt.Sprintf("aggregate metadata name %q is already registered", e.Name)
}
