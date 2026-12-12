// Package postgresql provides a PostgreSQL-backed EventStreamRepository.
package postgresql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/storage"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// uniqueViolationCode is the PostgreSQL SQLSTATE for a unique constraint
// violation (duplicate key).
const uniqueViolationCode = "23505"

// Querier is the subset of pgx operations the repository needs. It is satisfied
// by *pgxpool.Pool and pgx.Tx.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// selectColumns lists the persisted columns in read order (excluding the
// auto-generated id primary key).
const selectColumns = `stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events`

// Repository is a PostgreSQL-backed EventStreamRepository.
// The target table must have the columns id (bigint primary key), stream_id
// (text, not null), version (integer, not null), data (bytea, not null),
// schema (text, not null), first_event_occurred_on (timestamptz, not null),
// last_event_occurred_on (timestamptz, not null) and total_events (integer,
// not null), plus a unique index on (stream_id, version). ValidateSchema
// enforces this contract.
type Repository struct {
	db        Querier
	tableName string
}

// NewRepository builds a PostgreSQL event stream repository for the given
// table. The table name is a trusted identifier set at configuration time.
func NewRepository(db Querier, tableName string) *Repository {
	return &Repository{db: db, tableName: tableName}
}

// q resolves the querier for an operation: it prefers the ambient transaction
// injected via storage.WithTx (so an append can share a transaction with a relay
// outbox insert) and falls back to the pool otherwise.
func (r *Repository) q(ctx context.Context) Querier {
	if tx, ok := storage.TxFromContext(ctx); ok {
		return tx
	}
	return r.db
}

// ValidateSchema checks that the table exists, has the expected columns and
// constraints, and that the query is runnable.
func (r *Repository) ValidateSchema(ctx context.Context) error {
	if err := r.validateTable(ctx); err != nil {
		return err
	}
	return r.validateQuery(ctx)
}

// AppendToStream inserts a raw stream version. A concurrent write of the same
// stream+version surfaces as an EventStoreOptimisticConcurrencyError carrying
// the current latest version.
func (r *Repository) AppendToStream(ctx context.Context, raw eventstore.RawEventStreamVersion) error {
	_, err := r.q(ctx).Exec(ctx,
		"INSERT INTO "+r.tableName+`(stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events) VALUES($1,$2,$3,$4,$5,$6,$7)`,
		raw.StreamID.String(),
		int32(raw.Version),
		raw.Data,
		raw.Schema,
		raw.FirstEventOccurredOn,
		raw.LastEventOccurredOn,
		int32(raw.TotalEvents),
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == uniqueViolationCode {
			current, latestErr := r.ReadLatestVersion(ctx, raw.StreamID)
			if latestErr != nil {
				return latestErr
			}
			return eventstore.EventStoreOptimisticConcurrencyError{
				StreamID:       raw.StreamID,
				CurrentVersion: current,
				Cause:          err,
			}
		}
		return err
	}
	return nil
}

// ReadLatestVersion returns the highest version persisted for the stream, or
// golphin.MinVersion when the stream is empty.
func (r *Repository) ReadLatestVersion(ctx context.Context, streamID golphin.AggregateKey) (golphin.Version, error) {
	var version int32
	err := r.q(ctx).QueryRow(ctx,
		"SELECT COALESCE(MAX(version), 0) FROM "+r.tableName+" WHERE stream_id = $1",
		streamID.String(),
	).Scan(&version)
	if err != nil {
		return 0, err
	}
	return golphin.Version(version), nil
}

// ReadStream returns the full stream in ascending version order.
func (r *Repository) ReadStream(ctx context.Context, streamID golphin.AggregateKey) ([]eventstore.RawEventStreamVersion, error) {
	return r.readStream(ctx, "WHERE stream_id = $1 ORDER BY version", streamID.String())
}

// ReadStreamAfterVersion returns the stream versions after the given version.
func (r *Repository) ReadStreamAfterVersion(ctx context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]eventstore.RawEventStreamVersion, error) {
	return r.readStream(ctx, "WHERE stream_id = $1 AND version > $2 ORDER BY version", streamID.String(), int32(version))
}

// ReadStreamUpToVersion returns the stream versions up to the given version.
func (r *Repository) ReadStreamUpToVersion(ctx context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]eventstore.RawEventStreamVersion, error) {
	return r.readStream(ctx, "WHERE stream_id = $1 AND version <= $2 ORDER BY version", streamID.String(), int32(version))
}

// ReadStreamRange returns the stream versions in the given inclusive range.
func (r *Repository) ReadStreamRange(ctx context.Context, streamID golphin.AggregateKey, rng golphin.VersionRange) ([]eventstore.RawEventStreamVersion, error) {
	return r.readStream(ctx,
		"WHERE stream_id = $1 AND version >= $2 AND version <= $3 ORDER BY version",
		streamID.String(), int32(rng.Start()), int32(rng.End()),
	)
}

func (r *Repository) readStream(ctx context.Context, where string, args ...any) ([]eventstore.RawEventStreamVersion, error) {
	rows, err := r.q(ctx).Query(ctx, "SELECT "+selectColumns+" FROM "+r.tableName+" "+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []eventstore.RawEventStreamVersion
	for rows.Next() {
		raw, err := scanRaw(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, raw)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// scanner is the Scan surface shared by pgx.Row and pgx.Rows.
type scanner interface {
	Scan(dest ...any) error
}

func scanRaw(s scanner) (eventstore.RawEventStreamVersion, error) {
	var (
		streamID string
		version  int32
		schema   string
		data     []byte
		first    time.Time
		last     time.Time
		total    int32
	)
	if err := s.Scan(&streamID, &version, &data, &schema, &first, &last, &total); err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	key, err := golphin.ParseAggregateKey(streamID)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	return eventstore.RawEventStreamVersion{
		StreamID:             key,
		Version:              golphin.Version(version),
		Schema:               schema,
		Data:                 data,
		TotalEvents:          int(total),
		FirstEventOccurredOn: first,
		LastEventOccurredOn:  last,
	}, nil
}

// --- schema validation ---

type pgColumn struct {
	tableName  string
	columnName string
	isNullable bool
	udtName    string
}

type pgConstraint struct {
	tableName      string
	columnName     string
	constraintName string
	constraintType string
}

// expectedColumns describes the contract enforced by ValidateSchema.
var expectedColumns = []struct {
	name    string
	udtName string
}{
	{"id", "int8"},
	{"stream_id", "text"},
	{"schema", "text"},
	{"version", "int4"},
	{"data", "bytea"},
	{"first_event_occurred_on", "timestamptz"},
	{"last_event_occurred_on", "timestamptz"},
	{"total_events", "int4"},
}

func (r *Repository) validateTable(ctx context.Context) error {
	if err := r.validateTableExists(ctx); err != nil {
		return err
	}

	columns, err := r.retrieveColumns(ctx)
	if err != nil {
		return err
	}
	for _, expected := range expectedColumns {
		c, err := findColumn(columns, r.tableName, expected.name)
		if err != nil {
			return err
		}
		if c.udtName != expected.udtName {
			return fmt.Errorf("column %s.%s type must be %s, but it is %s instead", r.tableName, expected.name, expected.udtName, c.udtName)
		}
		if c.isNullable {
			return fmt.Errorf("column %s.%s must be not null", r.tableName, expected.name)
		}
	}

	constraints, err := r.retrieveConstraints(ctx)
	if err != nil {
		return err
	}

	idPK := false
	var streamIDUnique, versionUnique *pgConstraint
	for i := range constraints {
		c := &constraints[i]
		if strings.EqualFold(c.constraintType, "primary key") && c.columnName == "id" {
			idPK = true
		}
		if strings.EqualFold(c.constraintType, "unique") {
			switch c.columnName {
			case "stream_id":
				streamIDUnique = c
			case "version":
				versionUnique = c
			}
		}
	}
	if !idPK {
		return fmt.Errorf("primary key not found for column id from %s", r.tableName)
	}
	if streamIDUnique == nil || versionUnique == nil || streamIDUnique.constraintName != versionUnique.constraintName {
		return fmt.Errorf("unique index not found for columns stream_id and version from %s", r.tableName)
	}
	return nil
}

func (r *Repository) validateTableExists(ctx context.Context) error {
	var table string
	err := r.q(ctx).QueryRow(ctx,
		"SELECT table_name FROM information_schema.tables WHERE table_name = $1",
		r.tableName,
	).Scan(&table)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("table %s does not exist", r.tableName)
	}
	return err
}

func (r *Repository) retrieveColumns(ctx context.Context) ([]pgColumn, error) {
	rows, err := r.q(ctx).Query(ctx,
		"SELECT table_name, column_name, is_nullable, udt_name FROM information_schema.columns WHERE table_name = $1",
		r.tableName,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var columns []pgColumn
	for rows.Next() {
		var c pgColumn
		var nullable string
		if err := rows.Scan(&c.tableName, &c.columnName, &nullable, &c.udtName); err != nil {
			return nil, err
		}
		c.isNullable = nullable == "YES"
		columns = append(columns, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return columns, nil
}

func (r *Repository) retrieveConstraints(ctx context.Context) ([]pgConstraint, error) {
	rows, err := r.q(ctx).Query(ctx,
		"SELECT tco.table_name, kcu.column_name, tco.constraint_name, tco.constraint_type "+
			"FROM information_schema.table_constraints tco "+
			"JOIN information_schema.key_column_usage kcu "+
			"ON kcu.constraint_name = tco.constraint_name AND kcu.constraint_schema = tco.constraint_schema "+
			"WHERE tco.table_name = $1",
		r.tableName,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var constraints []pgConstraint
	for rows.Next() {
		var c pgConstraint
		if err := rows.Scan(&c.tableName, &c.columnName, &c.constraintName, &c.constraintType); err != nil {
			return nil, err
		}
		constraints = append(constraints, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return constraints, nil
}

func (r *Repository) validateQuery(ctx context.Context) error {
	rows, err := r.q(ctx).Query(ctx,
		"SELECT id, "+selectColumns+" FROM "+r.tableName+" WHERE stream_id = $1 AND version = $2",
		"<<validating_schema>>", int32(-1),
	)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		// drain the (empty) result set
	}
	return rows.Err()
}

func findColumn(columns []pgColumn, tableName, name string) (pgColumn, error) {
	for _, c := range columns {
		if c.columnName == name {
			return c, nil
		}
	}
	return pgColumn{}, fmt.Errorf("column %s.%s does not exist", tableName, name)
}

// Compile-time interface compliance.
var _ eventstore.EventStreamRepository = (*Repository)(nil)
