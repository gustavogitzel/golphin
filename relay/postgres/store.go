// Package postgres provides a PostgreSQL-backed relay.Store and the outbox
// append middleware that resolves BUG 1 (the txid snapshot gap that silently
// loses events under concurrent commits).
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/relay"
	"github.com/gustavogitzel/golphin/storage"
	"github.com/jackc/pgx/v5"
)

// beginnerQuerier is what the Store needs: open transactions (for ReadBatch) and
// run queries (for ValidateSchema). *pgxpool.Pool satisfies it, as does
// pgxmock.PgxPoolIface.
type beginnerQuerier interface {
	storage.TxBeginner
	storage.Querier
}

// Store is a PostgreSQL outbox implementing relay.Store.
//
// ReadBatch runs a single transaction:
//
//	BEGIN
//	  SELECT ... WHERE created_tx < pg_snapshot_xmin(pg_current_snapshot())
//	    ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED
//	  handle(entries)
//	  DELETE ... WHERE id = ANY($1)
//	COMMIT
//
// The xmin filter is the BUG 1 fix: it only returns rows whose creating
// transaction has committed before our snapshot, so a concurrent transaction
// that reserved a lower id but has not committed yet can never be skipped.
type Store struct {
	db        beginnerQuerier
	tableName string
}

// NewStore builds a Store against the given datasource and table. The table name
// is a trusted identifier set at configuration time.
func NewStore(db beginnerQuerier, tableName string) *Store {
	return &Store{db: db, tableName: tableName}
}

// ReadBatch implements relay.Store.
func (s *Store) ReadBatch(
	ctx context.Context,
	batchSize int,
	handle func(context.Context, []relay.OutboxEntry) error,
) (int, error) {
	var processed int
	err := storage.InTx(ctx, s.db, func(ctx context.Context) error {
		tx, ok := storage.TxFromContext(ctx)
		if !ok {
			return errors.New("relay/postgres: no transaction in context")
		}

		rows, err := tx.Query(ctx, s.selectBatchSQL(), batchSize)
		if err != nil {
			return err
		}
		entries, err := scanEntries(rows)
		rows.Close()
		if err != nil {
			return err
		}
		if len(entries) == 0 {
			return nil
		}

		if err := handle(ctx, entries); err != nil {
			return err
		}

		ids := make([]int64, len(entries))
		for i, e := range entries {
			ids[i] = e.ID
		}
		if _, err := tx.Exec(ctx, `DELETE FROM `+s.tableName+` WHERE id = ANY($1)`, ids); err != nil {
			return err
		}
		processed = len(entries)
		return nil
	})
	return processed, err
}

func (s *Store) selectBatchSQL() string {
	return `
SELECT id, aggregate_type, aggregate_id, version, data, schema_id, created_at
FROM ` + s.tableName + `
WHERE created_tx < pg_snapshot_xmin(pg_current_snapshot())
ORDER BY id
LIMIT $1
FOR UPDATE SKIP LOCKED`
}

func scanEntries(rows pgx.Rows) ([]relay.OutboxEntry, error) {
	var entries []relay.OutboxEntry
	for rows.Next() {
		var (
			e         relay.OutboxEntry
			aggType   string
			aggID     string
			version   int64
			schemaID  string
			createdAt time.Time
		)
		if err := rows.Scan(&e.ID, &aggType, &aggID, &version, &e.Data, &schemaID, &createdAt); err != nil {
			return nil, err
		}
		e.AggregateKey = golphin.AggregateKey{AggregateType: aggType, AggregateID: aggID}
		e.Version = golphin.Version(version)
		e.SchemaID = schemaID
		e.CreatedAt = createdAt
		entries = append(entries, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return entries, nil
}

// Stats reports the pending entry count and the highest outbox id.
func (s *Store) Stats(ctx context.Context) (relay.Stats, error) {
	var size, lag int64
	err := s.db.QueryRow(ctx,
		`SELECT COALESCE(count(*), 0), COALESCE(max(id), 0) FROM `+s.tableName,
	).Scan(&size, &lag)
	if err != nil {
		return relay.Stats{}, err
	}
	return relay.Stats{Size: size, Lag: lag}, nil
}

// --- schema validation ---

// expectedColumns describes the contract enforced by ValidateSchema.
var expectedColumns = []struct {
	name    string
	udtName string
}{
	{"id", "int8"},
	{"aggregate_type", "text"},
	{"aggregate_id", "text"},
	{"version", "int8"},
	{"data", "bytea"},
	{"schema_id", "text"},
	{"created_tx", "xid8"},
	{"created_at", "timestamptz"},
}

// ValidateSchema checks that the table exists with the expected columns (name,
// type, not-null). It does not create DDL — migrations live in the application,
// mirroring the eventstore/schemastore repositories.
func (s *Store) ValidateSchema(ctx context.Context) error {
	if err := s.validateTableExists(ctx); err != nil {
		return err
	}
	return s.validateColumns(ctx)
}

func (s *Store) validateTableExists(ctx context.Context) error {
	var table string
	err := s.db.QueryRow(ctx,
		"SELECT table_name FROM information_schema.tables WHERE table_name = $1",
		s.tableName,
	).Scan(&table)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("table %s does not exist", s.tableName)
	}
	return err
}

func (s *Store) validateColumns(ctx context.Context) error {
	rows, err := s.db.Query(ctx,
		"SELECT column_name, is_nullable, udt_name FROM information_schema.columns WHERE table_name = $1",
		s.tableName,
	)
	if err != nil {
		return err
	}
	defer rows.Close()

	type column struct {
		name     string
		nullable bool
		udtName  string
	}
	var columns []column
	for rows.Next() {
		var (
			c        column
			nullable string
		)
		if err := rows.Scan(&c.name, &nullable, &c.udtName); err != nil {
			return err
		}
		c.nullable = nullable == "YES"
		columns = append(columns, c)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	for _, expected := range expectedColumns {
		found := false
		for _, c := range columns {
			if c.name != expected.name {
				continue
			}
			found = true
			if c.udtName != expected.udtName {
				return fmt.Errorf("column %s.%s type must be %s, but it is %s instead", s.tableName, expected.name, expected.udtName, c.udtName)
			}
			if c.nullable {
				return fmt.Errorf("column %s.%s must be not null", s.tableName, expected.name)
			}
		}
		if !found {
			return fmt.Errorf("column %s.%s does not exist", s.tableName, expected.name)
		}
	}
	return nil
}
