// Package scylla provides a ScyllaDB/Cassandra-backed EventStreamRepository. It
// is
// The target table uses a composite primary key (id text, version bigint) with
// version as the clustering key. Each stream version is persisted as one row.
package scylla

import (
	"context"
	"fmt"
	"time"

	"github.com/gocql/gocql"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
)

// selectColumns lists the persisted columns in read order.
const selectColumns = "id, version, schema, data, total_events, first_event_occurred_on, last_event_occurred_on"

// Repository is a ScyllaDB-backed EventStreamRepository.
// The target table must have the columns id (text), version (bigint), schema
// (text), data (blob), total_events (int), first_event_occurred_on (timestamp)
// and last_event_occurred_on (timestamp) with a primary key on (id, version).
type Repository struct {
	db        Session
	tableName string
}

// NewRepository builds a ScyllaDB event stream repository for the given table.
// The table name is a trusted identifier set at configuration time.
func NewRepository(session *gocql.Session, tableName string) *Repository {
	return &Repository{db: NewSession(session), tableName: tableName}
}

// ValidateSchema is a no-op: ScyllaDB tables are provisioned out-of-band (e.g.
// by a migration job), so there is no migration to run at startup.
func (r *Repository) ValidateSchema(context.Context) error {
	return nil
}

// AppendToStream inserts a raw stream version. A concurrent write of the same
// stream+version surfaces as an EventStoreOptimisticConcurrencyError carrying
// the current latest version.
func (r *Repository) AppendToStream(ctx context.Context, raw eventstore.RawEventStreamVersion) error {
	applied, err := r.db.Query(
		"INSERT INTO "+r.tableName+" (id, version, schema, data, total_events, first_event_occurred_on, last_event_occurred_on) VALUES (?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS",
		raw.StreamID.String(),
		raw.Version.ToInt64(),
		raw.Schema,
		raw.Data,
		raw.TotalEvents,
		raw.FirstEventOccurredOn,
		raw.LastEventOccurredOn,
	).WithContext(ctx).MapScanCAS(map[string]interface{}{})
	if err != nil {
		return err
	}
	if !applied {
		current, latestErr := r.ReadLatestVersion(ctx, raw.StreamID)
		if latestErr != nil {
			return latestErr
		}
		return eventstore.EventStoreOptimisticConcurrencyError{
			StreamID:       raw.StreamID,
			CurrentVersion: current,
			Cause:          fmt.Errorf("stream version %d already exists", raw.Version),
		}
	}
	return nil
}

// ReadLatestVersion returns the highest version persisted for the stream, or
// golphin.MinVersion when the stream is empty.
func (r *Repository) ReadLatestVersion(ctx context.Context, streamID golphin.AggregateKey) (golphin.Version, error) {
	var version int64
	if err := r.db.Query(
		"SELECT max(version) FROM "+r.tableName+" WHERE id = ?",
		streamID.String(),
	).WithContext(ctx).Scan(&version); err != nil {
		return golphin.MinVersion, err
	}
	return golphin.Version(version), nil
}

// ReadStream returns the full stream in ascending version order.
func (r *Repository) ReadStream(ctx context.Context, streamID golphin.AggregateKey) ([]eventstore.RawEventStreamVersion, error) {
	return r.readStream(ctx, "WHERE id = ?", streamID.String())
}

// ReadStreamAfterVersion returns the stream versions after the given version.
func (r *Repository) ReadStreamAfterVersion(ctx context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]eventstore.RawEventStreamVersion, error) {
	return r.readStream(ctx, "WHERE id = ? AND version > ?", streamID.String(), version.ToInt64())
}

// ReadStreamUpToVersion returns the stream versions up to the given version.
func (r *Repository) ReadStreamUpToVersion(ctx context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]eventstore.RawEventStreamVersion, error) {
	return r.readStream(ctx, "WHERE id = ? AND version <= ?", streamID.String(), version.ToInt64())
}

// ReadStreamRange returns the stream versions in the given inclusive range.
func (r *Repository) ReadStreamRange(ctx context.Context, streamID golphin.AggregateKey, rng golphin.VersionRange) ([]eventstore.RawEventStreamVersion, error) {
	return r.readStream(ctx, "WHERE id = ? AND version >= ? AND version <= ?", streamID.String(), rng.Start().ToInt64(), rng.End().ToInt64())
}

// readStream runs the given WHERE clause (id is always the first bound value)
// and returns the matching versions in ascending order.
func (r *Repository) readStream(ctx context.Context, where string, args ...interface{}) ([]eventstore.RawEventStreamVersion, error) {
	iter := r.db.Query("SELECT "+selectColumns+" FROM "+r.tableName+" "+where+" ORDER BY version", args...).WithContext(ctx).Iter()
	defer iter.Close()

	var (
		id      string
		version int64
		schema  string
		data    []byte
		total   int
		first   time.Time
		last    time.Time
	)
	var out []eventstore.RawEventStreamVersion
	for iter.Scan(&id, &version, &schema, &data, &total, &first, &last) {
		key, err := golphin.ParseAggregateKey(id)
		if err != nil {
			return nil, err
		}
		out = append(out, eventstore.RawEventStreamVersion{
			StreamID:             key,
			Version:              golphin.Version(version),
			Schema:               schema,
			Data:                 data,
			TotalEvents:          total,
			FirstEventOccurredOn: first,
			LastEventOccurredOn:  last,
		})
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	return out, nil
}

// Compile-time interface compliance.
var _ eventstore.EventStreamRepository = (*Repository)(nil)
