// Package inmemory provides an in-memory EventStreamRepository.
// The backend stores stream versions in a map keyed by the stream id and
// guarded by a sync.RWMutex. It is deterministic and never evicts entries, so
// no stored data is ever dropped.
package inmemory

import (
	"context"
	"sort"
	"sync"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
)

// Repository is an in-memory EventStreamRepository.
type Repository struct {
	mu      sync.RWMutex
	streams map[string][]eventstore.RawEventStreamVersion
}

// NewRepository builds an empty in-memory event stream repository.
func NewRepository() *Repository {
	return &Repository{streams: make(map[string][]eventstore.RawEventStreamVersion)}
}

// ValidateSchema is a no-op for the in-memory backend.
func (r *Repository) ValidateSchema(context.Context) error { return nil }

// AppendToStream appends a stream version. A concurrent write of the same
// version surfaces as an EventStoreOptimisticConcurrencyError carrying the
// current latest version.
func (r *Repository) AppendToStream(_ context.Context, raw eventstore.RawEventStreamVersion) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := raw.StreamID.String()
	stream := r.streams[key]
	for _, existing := range stream {
		if existing.Version == raw.Version {
			return eventstore.EventStoreOptimisticConcurrencyError{
				StreamID:       raw.StreamID,
				CurrentVersion: latestVersion(stream),
			}
		}
	}
	r.streams[key] = insertSorted(stream, raw)
	return nil
}

// ReadLatestVersion returns the highest version persisted for the stream, or
// golphin.MinVersion when the stream is empty.
func (r *Repository) ReadLatestVersion(_ context.Context, streamID golphin.AggregateKey) (golphin.Version, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return latestVersion(r.streams[streamID.String()]), nil
}

// ReadStream returns the full stream in ascending version order.
func (r *Repository) ReadStream(_ context.Context, streamID golphin.AggregateKey) ([]eventstore.RawEventStreamVersion, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return cloneStream(r.streams[streamID.String()]), nil
}

// ReadStreamAfterVersion returns the stream versions after the given version.
func (r *Repository) ReadStreamAfterVersion(_ context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]eventstore.RawEventStreamVersion, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return filterStream(r.streams[streamID.String()], func(v golphin.Version) bool { return v > version }), nil
}

// ReadStreamUpToVersion returns the stream versions up to the given version.
func (r *Repository) ReadStreamUpToVersion(_ context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]eventstore.RawEventStreamVersion, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return filterStream(r.streams[streamID.String()], func(v golphin.Version) bool { return v <= version }), nil
}

// ReadStreamRange returns the stream versions in the given inclusive range.
func (r *Repository) ReadStreamRange(_ context.Context, streamID golphin.AggregateKey, rng golphin.VersionRange) ([]eventstore.RawEventStreamVersion, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return filterStream(r.streams[streamID.String()], rng.Contains), nil
}

// latestVersion returns the version of the last element of a sorted stream, or
// golphin.MinVersion when the stream is empty.
func latestVersion(stream []eventstore.RawEventStreamVersion) golphin.Version {
	if len(stream) == 0 {
		return golphin.MinVersion
	}
	return stream[len(stream)-1].Version
}

// insertSorted appends raw to the version-sorted slice, keeping it sorted.
func insertSorted(stream []eventstore.RawEventStreamVersion, raw eventstore.RawEventStreamVersion) []eventstore.RawEventStreamVersion {
	i := sort.Search(len(stream), func(i int) bool { return stream[i].Version >= raw.Version })
	stream = append(stream, eventstore.RawEventStreamVersion{})
	copy(stream[i+1:], stream[i:])
	stream[i] = raw
	return stream
}

// filterStream returns a fresh slice with the versions matching the predicate,
// preserving order. It returns nil when nothing matches.
func filterStream(stream []eventstore.RawEventStreamVersion, keep func(golphin.Version) bool) []eventstore.RawEventStreamVersion {
	var out []eventstore.RawEventStreamVersion
	for _, raw := range stream {
		if keep(raw.Version) {
			out = append(out, raw)
		}
	}
	return out
}

// cloneStream returns a copy of the stream, or nil when the stream is empty.
func cloneStream(stream []eventstore.RawEventStreamVersion) []eventstore.RawEventStreamVersion {
	if stream == nil {
		return nil
	}
	return append([]eventstore.RawEventStreamVersion(nil), stream...)
}

// Compile-time interface compliance.
var _ eventstore.EventStreamRepository = (*Repository)(nil)
