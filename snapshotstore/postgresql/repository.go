// Package postgresql provides a PostgreSQL-backed SnapshotRepository.
package postgresql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
	"github.com/gustavogitzel/golphin/storage"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Querier is the subset of pgx operations the repository needs. It is satisfied
// by *pgxpool.Pool and pgx.Tx.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// selectColumns lists the persisted columns in read order (excluding the
// auto-generated id primary key).
const selectColumns = `snapshot_id, version, data, "schema", taken_on`

// Repository is a PostgreSQL-backed SnapshotRepository.
// The target table must have the columns id (bigint primary key), snapshot_id
// (text, not null), version (integer, not null), data (bytea, not null), schema
// (text, not null) and taken_on (timestamptz, not null). For the AllVersions
// mode a unique index on (snapshot_id, version) is required; for the
// LatestVersion mode a unique index on (snapshot_id) alone is required.
// ValidateSchema enforces this contract.
type Repository struct {
	db              Querier
	tableName       string
	persistenceMode snapshotstore.SnapshotPersistenceMode
}

// NewRepository builds a PostgreSQL snapshot repository for the given table and
// persistence mode. The table name is a trusted identifier set at configuration
// time.
func NewRepository(db Querier, tableName string, mode snapshotstore.SnapshotPersistenceMode) *Repository {
	return &Repository{db: db, tableName: tableName, persistenceMode: mode}
}

// q resolves the querier for an operation: it prefers the ambient transaction
// injected via storage.WithTx (so a save can share a transaction with a relay
// outbox insert) and falls back to the pool otherwise.
func (r *Repository) q(ctx context.Context) Querier {
	if tx, ok := storage.TxFromContext(ctx); ok {
		return tx
	}
	return r.db
}

// PersistenceMode returns the configured persistence mode.
func (r *Repository) PersistenceMode() snapshotstore.SnapshotPersistenceMode {
	return r.persistenceMode
}

// ValidateSchema checks that the table exists, has the expected columns and
// constraints, and that the query is runnable.
func (r *Repository) ValidateSchema(ctx context.Context) error {
	if err := r.validateTable(ctx); err != nil {
		return err
	}
	return r.validateQuery(ctx)
}

// SaveSnapshot inserts or updates the snapshot according to the persistence
// mode. A concurrent write of the same (or a newer) snapshot surfaces as a
// SnapshotStoreOptimisticConcurrencyError.
func (r *Repository) SaveSnapshot(ctx context.Context, raw snapshotstore.RawAggregateSnapshot) error {
	tag, err := r.q(ctx).Exec(ctx,
		"INSERT INTO "+r.tableName+`(snapshot_id, version, data, "schema", taken_on) VALUES($1,$2,$3,$4,$5) `+r.onConflict(),
		raw.SnapshotID.String(),
		int32(raw.Version),
		raw.Data,
		raw.Schema,
		raw.TakenOn,
	)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		current, latestErr := r.ReadLatestVersion(ctx, raw.SnapshotID)
		if latestErr != nil {
			return latestErr
		}
		return snapshotstore.SnapshotStoreOptimisticConcurrencyError{
			SnapshotID:     raw.SnapshotID,
			CurrentVersion: current,
		}
	}
	return nil
}

// ReadSnapshot returns the snapshot at the given version, or nil when absent.
func (r *Repository) ReadSnapshot(ctx context.Context, id golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	raw, err := r.readOne(ctx,
		"WHERE snapshot_id = $1 AND version = $2",
		id.String(), int32(version),
	)
	if err != nil {
		return nil, err
	}
	return raw, nil
}

// ReadLatestSnapshot returns the highest-version snapshot, or nil when absent.
func (r *Repository) ReadLatestSnapshot(ctx context.Context, id golphin.AggregateKey) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readOne(ctx, "WHERE snapshot_id = $1 ORDER BY version DESC LIMIT 1", id.String())
}

// ReadLatestSnapshotAfterVersion returns the highest-version snapshot after the
// given version, or nil when absent.
func (r *Repository) ReadLatestSnapshotAfterVersion(ctx context.Context, id golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readOne(ctx, "WHERE snapshot_id = $1 AND version > $2 ORDER BY version DESC LIMIT 1", id.String(), int32(version))
}

// ReadLatestSnapshotUpToVersion returns the highest-version snapshot up to the
// given version, or nil when absent.
func (r *Repository) ReadLatestSnapshotUpToVersion(ctx context.Context, id golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readOne(ctx, "WHERE snapshot_id = $1 AND version <= $2 ORDER BY version DESC LIMIT 1", id.String(), int32(version))
}

// ReadLatestVersion returns the highest persisted version, or golphin.MinVersion
// when absent.
func (r *Repository) ReadLatestVersion(ctx context.Context, id golphin.AggregateKey) (golphin.Version, error) {
	var version int32
	err := r.q(ctx).QueryRow(ctx,
		"SELECT COALESCE(MAX(version), 0) FROM "+r.tableName+" WHERE snapshot_id = $1",
		id.String(),
	).Scan(&version)
	if err != nil {
		return 0, err
	}
	return golphin.Version(version), nil
}

// RemoveSnapshot deletes the snapshot at the given version.
func (r *Repository) RemoveSnapshot(ctx context.Context, id golphin.AggregateKey, version golphin.Version) error {
	_, err := r.q(ctx).Exec(ctx,
		"DELETE FROM "+r.tableName+" WHERE snapshot_id = $1 AND version = $2",
		id.String(), int32(version),
	)
	return err
}

// RemoveSnapshots deletes all snapshots of the aggregate.
func (r *Repository) RemoveSnapshots(ctx context.Context, id golphin.AggregateKey) error {
	_, err := r.q(ctx).Exec(ctx,
		"DELETE FROM "+r.tableName+" WHERE snapshot_id = $1",
		id.String(),
	)
	return err
}

func (r *Repository) readOne(ctx context.Context, where string, args ...any) (*snapshotstore.RawAggregateSnapshot, error) {
	rows, err := r.q(ctx).Query(ctx, "SELECT "+selectColumns+" FROM "+r.tableName+" "+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, nil
	}
	raw, err := scanRaw(rows)
	if err != nil {
		return nil, err
	}
	return raw, nil
}

type scanner interface {
	Scan(dest ...any) error
}

func scanRaw(s scanner) (*snapshotstore.RawAggregateSnapshot, error) {
	var (
		snapshotID string
		version    int32
		schema     string
		data       []byte
		takenOn    time.Time
	)
	if err := s.Scan(&snapshotID, &version, &data, &schema, &takenOn); err != nil {
		return nil, err
	}
	key, err := golphin.ParseAggregateKey(snapshotID)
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

func (r *Repository) onConflict() string {
	switch r.persistenceMode {
	case snapshotstore.AllVersions:
		return "ON CONFLICT (snapshot_id, version) DO NOTHING"
	case snapshotstore.LatestVersion:
		return "ON CONFLICT (snapshot_id) DO UPDATE SET version = EXCLUDED.version, data = EXCLUDED.data, \"schema\" = EXCLUDED.\"schema\", taken_on = EXCLUDED.taken_on WHERE " + r.tableName + ".version <= EXCLUDED.version"
	default:
		return ""
	}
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

var expectedColumns = []struct {
	name    string
	udtName string
}{
	{"id", "int8"},
	{"snapshot_id", "text"},
	{"version", "int4"},
	{"data", "bytea"},
	{"schema", "text"},
	{"taken_on", "timestamptz"},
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
	var snapshotIDUnique, versionUnique *pgConstraint
	for i := range constraints {
		c := &constraints[i]
		if strings.EqualFold(c.constraintType, "primary key") && c.columnName == "id" {
			idPK = true
		}
		if strings.EqualFold(c.constraintType, "unique") {
			switch c.columnName {
			case "snapshot_id":
				snapshotIDUnique = c
			case "version":
				versionUnique = c
			}
		}
	}
	if !idPK {
		return fmt.Errorf("primary key not found for column id from %s", r.tableName)
	}

	switch r.persistenceMode {
	case snapshotstore.AllVersions:
		if snapshotIDUnique == nil || versionUnique == nil || snapshotIDUnique.constraintName != versionUnique.constraintName {
			return fmt.Errorf("unique index not found for columns snapshot_id and version from %s", r.tableName)
		}
	case snapshotstore.LatestVersion:
		if snapshotIDUnique == nil {
			return fmt.Errorf("unique index not found for column snapshot_id from %s", r.tableName)
		}
		if versionUnique != nil {
			return fmt.Errorf("column version must not be part of unique index from %s", r.tableName)
		}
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
		"SELECT id, "+selectColumns+" FROM "+r.tableName+" WHERE snapshot_id = $1 AND version = $2",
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
var _ snapshotstore.SnapshotRepository = (*Repository)(nil)
