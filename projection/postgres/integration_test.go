package postgres

import (
	"context"
	_ "embed"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/projection"
	"github.com/gustavogitzel/golphin/storage"
	"github.com/jackc/pgx/v5/pgxpool"
)

// errRollback is a sentinel used to force storage.InTx to roll back.
var errRollback = errors.New("rollback sentinel")

//go:embed schema.sql
var schemaSQL string

// testDB connects to a real PostgreSQL (docker-compose: postgres:16-alpine),
// applies the projection checkpoint schema, and truncates the table. It skips
// when -short is set or the database is not reachable. Override the DSN with
// GOLPHIN_TEST_POSTGRES_URL.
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

	if _, err := pool.Exec(ctx, schemaSQL); err != nil {
		pool.Close()
		t.Fatalf("apply schema: %v", err)
	}
	if _, err := pool.Exec(ctx, "TRUNCATE projection_checkpoint"); err != nil {
		pool.Close()
		t.Fatalf("truncate projection_checkpoint: %v", err)
	}
	return pool
}

func TestGetSetRoundTrip(t *testing.T) {
	pool := testDB(t)
	defer pool.Close()
	store := NewStore(pool, testTable)

	ctx := context.Background()

	// Unknown → zero-value, no error.
	cp, err := store.Get(ctx, "order-summary")
	if err != nil {
		t.Fatalf("Get(unknown) error = %v", err)
	}
	if cp.LastGlobalID != 0 {
		t.Fatalf("Get(unknown) LastGlobalID = %d, want 0", cp.LastGlobalID)
	}

	// Set → Get round-trip.
	now := time.Now().UTC()
	if err := store.Set(ctx, "order-summary", projection.Checkpoint{LastGlobalID: 42, UpdatedAt: now}); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	cp, err = store.Get(ctx, "order-summary")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if cp.LastGlobalID != 42 {
		t.Fatalf("Get() LastGlobalID = %d, want 42", cp.LastGlobalID)
	}
	if !cp.UpdatedAt.Equal(now) {
		t.Fatalf("Get() UpdatedAt = %v, want %v", cp.UpdatedAt, now)
	}

	// Upsert (same subscription) overwrites.
	if err := store.Set(ctx, "order-summary", projection.Checkpoint{LastGlobalID: 99, UpdatedAt: now}); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	cp, err = store.Get(ctx, "order-summary")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if cp.LastGlobalID != 99 {
		t.Fatalf("Get() LastGlobalID = %d, want 99 (upsert)", cp.LastGlobalID)
	}
}

// TestSetIsTxAware proves the checkpoint store joins the ambient transaction:
// two Set calls inside one storage.InTx commit atomically (both visible), and a
// rollback persists neither.
func TestSetIsTxAware(t *testing.T) {
	pool := testDB(t)
	defer pool.Close()
	store := NewStore(pool, testTable)

	ctx := context.Background()
	now := time.Now().UTC()

	// Rollback: neither Set is persisted.
	err := storage.InTx(ctx, pool, func(ctx context.Context) error {
		if err := store.Set(ctx, "a", projection.Checkpoint{LastGlobalID: 1, UpdatedAt: now}); err != nil {
			return err
		}
		if err := store.Set(ctx, "b", projection.Checkpoint{LastGlobalID: 2, UpdatedAt: now}); err != nil {
			return err
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("InTx() error = %v, want %v", err, errRollback)
	}
	for _, name := range []projection.SubscriptionName{"a", "b"} {
		cp, err := store.Get(ctx, name)
		if err != nil {
			t.Fatalf("Get(%s) error = %v", name, err)
		}
		if cp.LastGlobalID != 0 {
			t.Fatalf("Get(%s) LastGlobalID = %d, want 0 (rolled back)", name, cp.LastGlobalID)
		}
	}

	// Commit: both persisted.
	err = storage.InTx(ctx, pool, func(ctx context.Context) error {
		if err := store.Set(ctx, "a", projection.Checkpoint{LastGlobalID: 10, UpdatedAt: now}); err != nil {
			return err
		}
		if err := store.Set(ctx, "b", projection.Checkpoint{LastGlobalID: 20, UpdatedAt: now}); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("InTx() error = %v", err)
	}
	want := map[projection.SubscriptionName]int64{"a": 10, "b": 20}
	for name, wantID := range want {
		cp, err := store.Get(ctx, name)
		if err != nil {
			t.Fatalf("Get(%s) error = %v", name, err)
		}
		if cp.LastGlobalID != wantID {
			t.Fatalf("Get(%s) LastGlobalID = %d, want %d (committed)", name, cp.LastGlobalID, wantID)
		}
	}
}
