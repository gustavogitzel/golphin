package snapshotstore

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// SnapshotRepository is the persistence port of the snapshot store. Concrete
// backends (PostgreSQL, Scylla, DynamoDB, S3, in-memory) implement it.
type SnapshotRepository interface {
	// PersistenceMode reports how this repository persists snapshots.
	PersistenceMode() SnapshotPersistenceMode

	// ValidateSchema validates the underlying snapshot storage (e.g. runs a
	// migration). It is invoked by the application on startup.
	ValidateSchema(ctx context.Context) error

	SaveSnapshot(ctx context.Context, snapshot RawAggregateSnapshot) error

	// ReadSnapshot returns the snapshot at the given version, or nil when absent.
	ReadSnapshot(ctx context.Context, snapshotID golphin.AggregateKey, version golphin.Version) (*RawAggregateSnapshot, error)

	// ReadLatestSnapshot returns the highest-version snapshot, or nil when absent.
	ReadLatestSnapshot(ctx context.Context, snapshotID golphin.AggregateKey) (*RawAggregateSnapshot, error)

	// ReadLatestSnapshotAfterVersion returns the highest-version snapshot after
	// the given version, or nil when absent.
	ReadLatestSnapshotAfterVersion(ctx context.Context, snapshotID golphin.AggregateKey, version golphin.Version) (*RawAggregateSnapshot, error)

	// ReadLatestSnapshotUpToVersion returns the highest-version snapshot up to the
	// given version, or nil when absent.
	ReadLatestSnapshotUpToVersion(ctx context.Context, snapshotID golphin.AggregateKey, version golphin.Version) (*RawAggregateSnapshot, error)

	// ReadLatestVersion returns the highest persisted snapshot version, or
	// golphin.MinVersion when absent.
	ReadLatestVersion(ctx context.Context, snapshotID golphin.AggregateKey) (golphin.Version, error)

	RemoveSnapshot(ctx context.Context, snapshotID golphin.AggregateKey, version golphin.Version) error

	RemoveSnapshots(ctx context.Context, snapshotID golphin.AggregateKey) error
}
