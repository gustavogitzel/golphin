package postgres

import (
	"context"
	_ "embed"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schemaSQL string

//go:embed snapshot_schema.sql
var snapshotSchemaSQL string

const insertOutboxSQL = `INSERT INTO event_outbox (aggregate_type, aggregate_id, version, data, schema_id) VALUES ($1,$2,$3,$4,$5)`

// testDB connects to a real PostgreSQL (docker-compose: postgres:16-alpine),
// applies the event and snapshot outbox schemas, and truncates both tables. It
// skips when -short is set or the database is not reachable. Override the DSN
// with GOLPHIN_TEST_POSTGRES_URL.
func testDB(t *testing.T) *pgxpool.Pool {
	if testing.Short() {
		t.Skip("skipping integration test in -short mode")
	}
	dsn := os.Getenv("GOLPHIN_TEST_POSTGRES_URL")
	if dsn == "" {
		dsn = "postgres://golphin:golphin@localhost:5432/golphin"
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("skipping integration test: cannot build pool: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Skipf("skipping integration test: postgres not reachable: %v", err)
	}

	for _, ddl := range []string{schemaSQL, snapshotSchemaSQL} {
		if _, err := pool.Exec(ctx, ddl); err != nil {
			pool.Close()
			t.Fatalf("apply schema: %v", err)
		}
	}
	for _, table := range []string{"event_outbox", "snapshot_outbox"} {
		if _, err := pool.Exec(ctx, "TRUNCATE "+table); err != nil {
			pool.Close()
			t.Fatalf("truncate %s: %v", table, err)
		}
	}
	return pool
}
