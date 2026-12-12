// Package inmemory provides an in-memory SnapshotRepository.
// The backend stores snapshots in a map keyed by the snapshot id and guarded by
// a sync.RWMutex. It is deterministic and never evicts entries, so no stored
// data is ever dropped.
package inmemory

import (
	"context"
	"sync"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

// Repository is an in-memory SnapshotRepository.
type Repository struct {
	mu        sync.RWMutex
	snapshots map[string]map[golphin.Version]snapshotstore.RawAggregateSnapshot
}

// NewRepository builds an empty in-memory snapshot repository.
func NewRepository() *Repository {
	return &Repository{snapshots: make(map[string]map[golphin.Version]snapshotstore.RawAggregateSnapshot)}
}

// PersistenceMode reports AllVersions: every snapshot version is kept.
func (r *Repository) PersistenceMode() snapshotstore.SnapshotPersistenceMode {
	return snapshotstore.AllVersions
}

// ValidateSchema is a no-op for the in-memory backend.
func (r *Repository) ValidateSchema(context.Context) error { return nil }

// SaveSnapshot stores a snapshot. Saving an already-persisted version surfaces
// as a SnapshotStoreOptimisticConcurrencyError carrying the current latest
// version.
func (r *Repository) SaveSnapshot(_ context.Context, raw snapshotstore.RawAggregateSnapshot) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := raw.SnapshotID.String()
	versions := r.snapshots[key]
	if _, exists := versions[raw.Version]; exists {
		return snapshotstore.SnapshotStoreOptimisticConcurrencyError{
			SnapshotID:     raw.SnapshotID,
			CurrentVersion: latestVersion(versions),
		}
	}
	if versions == nil {
		versions = make(map[golphin.Version]snapshotstore.RawAggregateSnapshot)
		r.snapshots[key] = versions
	}
	versions[raw.Version] = raw
	return nil
}

// ReadSnapshot returns the snapshot at the given version, or nil when absent.
func (r *Repository) ReadSnapshot(_ context.Context, id golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	raw, ok := r.snapshots[id.String()][version]
	if !ok {
		return nil, nil
	}
	return &raw, nil
}

// ReadLatestSnapshot returns the highest-version snapshot, or nil when absent.
func (r *Repository) ReadLatestSnapshot(_ context.Context, id golphin.AggregateKey) (*snapshotstore.RawAggregateSnapshot, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.latestSnapshot(id, func(golphin.Version) bool { return true }), nil
}

// ReadLatestSnapshotAfterVersion returns the highest-version snapshot after the
// given version, or nil when absent.
func (r *Repository) ReadLatestSnapshotAfterVersion(_ context.Context, id golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.latestSnapshot(id, func(v golphin.Version) bool { return v > version }), nil
}

// ReadLatestSnapshotUpToVersion returns the highest-version snapshot up to the
// given version, or nil when absent.
func (r *Repository) ReadLatestSnapshotUpToVersion(_ context.Context, id golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.latestSnapshot(id, func(v golphin.Version) bool { return v <= version }), nil
}

// ReadLatestVersion returns the highest persisted snapshot version, or
// golphin.MinVersion when absent.
func (r *Repository) ReadLatestVersion(_ context.Context, id golphin.AggregateKey) (golphin.Version, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return latestVersion(r.snapshots[id.String()]), nil
}

// RemoveSnapshot deletes the snapshot at the given version.
func (r *Repository) RemoveSnapshot(_ context.Context, id golphin.AggregateKey, version golphin.Version) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.snapshots[id.String()], version)
	return nil
}

// RemoveSnapshots deletes all snapshots of the aggregate.
func (r *Repository) RemoveSnapshots(_ context.Context, id golphin.AggregateKey) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.snapshots, id.String())
	return nil
}

// latestSnapshot returns a pointer to the highest-version snapshot matching the
// predicate, or nil when none matches. Callers must hold the read lock.
func (r *Repository) latestSnapshot(id golphin.AggregateKey, keep func(golphin.Version) bool) *snapshotstore.RawAggregateSnapshot {
	versions := r.snapshots[id.String()]
	var best golphin.Version
	found := false
	for v := range versions {
		if keep(v) && (!found || v > best) {
			best = v
			found = true
		}
	}
	if !found {
		return nil
	}
	raw := versions[best]
	return &raw
}

// latestVersion returns the highest version present in the map, or
// golphin.MinVersion when empty.
func latestVersion(versions map[golphin.Version]snapshotstore.RawAggregateSnapshot) golphin.Version {
	best := golphin.MinVersion
	for v := range versions {
		if v > best {
			best = v
		}
	}
	return best
}

// Compile-time interface compliance.
var _ snapshotstore.SnapshotRepository = (*Repository)(nil)
