package postgres

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/projection"
	"github.com/gustavogitzel/golphin/storage"
)

// Source is a PostgreSQL projection.Source: it reads the global ordered event
// stream table with a snapshot-xmin filter so the projection manager never skips
// a row whose creating transaction reserved a lower id but has not committed yet
// (the same BUG 1 fix as the relay outbox). The table must expose id BIGSERIAL,
// stream_id text, version integer, data bytea, "schema" text and created_tx XID8
// (added by the projection migration).
type Source struct {
	db        storage.Querier
	tableName string
}

// NewSource builds a Source against the given datasource and table. The table
// name is a trusted identifier set at configuration time.
func NewSource(db storage.Querier, tableName string) *Source {
	return &Source{db: db, tableName: tableName}
}

// ReadAfter implements projection.Source.
func (s *Source) ReadAfter(ctx context.Context, after int64, limit int) ([]projection.EventRecord, error) {
	rows, err := s.db.Query(ctx,
		`SELECT id, stream_id, version, data, "schema" FROM `+s.tableName+` WHERE id > $1 AND created_tx < pg_snapshot_xmin(pg_current_snapshot()) ORDER BY id LIMIT $2`,
		after, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []projection.EventRecord
	for rows.Next() {
		var (
			rec      projection.EventRecord
			streamID string
			version  int32
			schema   string
			data     []byte
		)
		if err := rows.Scan(&rec.GlobalID, &streamID, &version, &data, &schema); err != nil {
			return nil, err
		}
		key, err := golphin.ParseAggregateKey(streamID)
		if err != nil {
			return nil, err
		}
		rec.AggregateKey = key
		rec.Version = golphin.Version(version)
		rec.Data = data
		rec.SchemaID = schema
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// Head implements projection.HeadProvider: the highest committed global id (0
// when the stream is empty).
func (s *Source) Head(ctx context.Context) (int64, error) {
	var head int64
	err := s.db.QueryRow(ctx, `SELECT COALESCE(max(id), 0) FROM `+s.tableName).Scan(&head)
	return head, err
}

// Compile-time interface compliance.
var _ projection.Source = (*Source)(nil)
var _ projection.HeadProvider = (*Source)(nil)
