// Package scylla provides a ScyllaDB/Cassandra-backed SnapshotRepository.
// The target table uses a composite primary key (id text, version bigint) with
// version as the clustering key. Each snapshot version is persisted as one row.
package scylla

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gocql/gocql"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

// selectColumns lists the persisted columns in read order.
const selectColumns = "id, version, schema, data, taken_on"

// Repository is a ScyllaDB-backed SnapshotRepository. It always persists in the
// AllVersions mode: every snapshot version is kept as a separate row.
// The target table must have the columns id (text), version (bigint), schema
// (text), data (blob) and taken_on (timestamp) with a primary key on
// (id, version).
type Repository struct {
	db        Session
	tableName string
}

// NewRepository builds a ScyllaDB snapshot repository for the given table. The
// table name is a trusted identifier set at configuration time.
func NewRepository(session *gocql.Session, tableName string) *Repository {
	return &Repository{db: NewSession(session), tableName: tableName}
}

// PersistenceMode returns the AllVersions constant: ScyllaDB keeps every
// snapshot version as a separate row.
func (r *Repository) PersistenceMode() snapshotstore.SnapshotPersistenceMode {
	return snapshotstore.AllVersions
}

// ValidateSchema is a no-op: ScyllaDB tables are provisioned out-of-band (e.g.
// by a migration job), so there is no migration to run at startup.
func (r *Repository) ValidateSchema(context.Context) error {
	return nil
}

// SaveSnapshot writes a snapshot. A concurrent write of the same snapshot
// surfaces as a SnapshotStoreOptimisticConcurrencyError carrying the current
// latest version.
func (r *Repository) SaveSnapshot(ctx context.Context, raw snapshotstore.RawAggregateSnapshot) error {
	applied, err := r.db.Query(
		"INSERT INTO "+r.tableName+" (id, version, schema, data, taken_on) VALUES (?, ?, ?, ?, ?) IF NOT EXISTS",
		raw.SnapshotID.String(),
		raw.Version.ToInt64(),
		raw.Schema,
		raw.Data,
		raw.TakenOn,
	).WithContext(ctx).MapScanCAS(map[string]interface{}{})
	if err != nil {
		return err
	}
	if !applied {
		current, latestErr := r.ReadLatestVersion(ctx, raw.SnapshotID)
		if latestErr != nil {
			return latestErr
		}
		return snapshotstore.SnapshotStoreOptimisticConcurrencyError{
			SnapshotID:     raw.SnapshotID,
			CurrentVersion: current,
			Cause:          fmt.Errorf("snapshot version %d already exists", raw.Version),
		}
	}
	return nil
}

// ReadSnapshot returns the snapshot at the given version, or nil when absent.
func (r *Repository) ReadSnapshot(ctx context.Context, id golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readOne(ctx, "WHERE id = ? AND version = ?", id.String(), version.ToInt64())
}

// ReadLatestSnapshot returns the highest-version snapshot, or nil when absent.
func (r *Repository) ReadLatestSnapshot(ctx context.Context, id golphin.AggregateKey) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readOne(ctx, "WHERE id = ?", id.String())
}

// ReadLatestSnapshotAfterVersion returns the highest-version snapshot after the
// given version, or nil when absent.
func (r *Repository) ReadLatestSnapshotAfterVersion(ctx context.Context, id golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readOne(ctx, "WHERE id = ? AND version > ?", id.String(), version.ToInt64())
}

// ReadLatestSnapshotUpToVersion returns the highest-version snapshot up to the
// given version, or nil when absent.
func (r *Repository) ReadLatestSnapshotUpToVersion(ctx context.Context, id golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readOne(ctx, "WHERE id = ? AND version <= ?", id.String(), version.ToInt64())
}

// ReadLatestVersion returns the highest persisted snapshot version, or
// golphin.MinVersion when absent.
func (r *Repository) ReadLatestVersion(ctx context.Context, id golphin.AggregateKey) (golphin.Version, error) {
	var version int64
	if err := r.db.Query(
		"SELECT max(version) FROM "+r.tableName+" WHERE id = ?",
		id.String(),
	).WithContext(ctx).Scan(&version); err != nil {
		return golphin.MinVersion, err
	}
	return golphin.Version(version), nil
}

// RemoveSnapshot deletes the snapshot at the given version.
func (r *Repository) RemoveSnapshot(ctx context.Context, id golphin.AggregateKey, version golphin.Version) error {
	return r.db.Query(
		"DELETE FROM "+r.tableName+" WHERE id = ? AND version = ?",
		id.String(), version.ToInt64(),
	).WithContext(ctx).Exec()
}

// RemoveSnapshots deletes all snapshots of the aggregate.
func (r *Repository) RemoveSnapshots(ctx context.Context, id golphin.AggregateKey) error {
	return r.db.Query(
		"DELETE FROM "+r.tableName+" WHERE id = ?",
		id.String(),
	).WithContext(ctx).Exec()
}

// readOne runs the given WHERE clause (latest-first) limited to one result and
// maps it to a snapshot, or returns nil when absent.
func (r *Repository) readOne(ctx context.Context, where string, args ...interface{}) (*snapshotstore.RawAggregateSnapshot, error) {
	var (
		id      string
		version int64
		schema  string
		data    []byte
		takenOn time.Time
	)
	err := r.db.Query("SELECT "+selectColumns+" FROM "+r.tableName+" "+where+" ORDER BY version DESC LIMIT 1", args...).WithContext(ctx).Scan(&id, &version, &schema, &data, &takenOn)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	key, err := golphin.ParseAggregateKey(id)
	if err != nil {
		return nil, err
	}
	return &snapshotstore.RawAggregateSnapshot{
		SnapshotID: key,
		Version:    golphin.Version(version),
		Schema:     schema,
		Data:       data,
		TakenOn:    takenOn,
	}, nil
}

// Compile-time interface compliance.
var _ snapshotstore.SnapshotRepository = (*Repository)(nil)
