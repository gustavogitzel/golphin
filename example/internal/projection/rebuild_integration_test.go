package projection

import (
	"context"
	"os"
	"testing"

	"github.com/gustavogitzel/golphin"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/jackc/pgx/v5/pgxpool"
)

const orderSummarySchema = `
CREATE TABLE IF NOT EXISTS order_summary (
    aggregate_id TEXT PRIMARY KEY,
    customer_id  TEXT NOT NULL,
    amount       INTEGER NOT NULL,
    status       TEXT NOT NULL,
    last_version BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS order_summary_customer_id_idx ON order_summary (customer_id);`

// testDB connects to a real PostgreSQL, applies the order_summary schema and
// truncates the table. Skips in -short or when the database is unreachable.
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
	if _, err := pool.Exec(ctx, orderSummarySchema); err != nil {
		pool.Close()
		t.Fatalf("apply schema: %v", err)
	}
	if _, err := pool.Exec(ctx, "TRUNCATE order_summary"); err != nil {
		pool.Close()
		t.Fatalf("truncate order_summary: %v", err)
	}
	return pool
}

func apply(t *testing.T, proj *OrderSummaryProjection, esv golphin.EventStreamVersion[orderdomain.OrderID, orderdomain.OrderEvent]) {
	t.Helper()
	if err := proj.Apply(context.Background(), esv); err != nil {
		t.Fatalf("Apply(%v) error = %v", esv.Version, err)
	}
}

// TestRebuildIsDeterministic proves the full read path: the projection builds
// the read model (fold + version-guarded upsert), the query finds orders by
// customer, and a reset + re-apply (replay) rebuilds the identical result.
func TestRebuildIsDeterministic(t *testing.T) {
	pool := testDB(t)
	defer pool.Close()
	ctx := context.Background()

	store := NewSummaryStore(pool)
	proj := NewOrderSummaryProjection(store)

	// 3 orders: order-1 (cust-a, created), order-2 (cust-a, created→paid),
	// order-3 (cust-b, created).
	events := []golphin.EventStreamVersion[orderdomain.OrderID, orderdomain.OrderEvent]{
		esv(1, orderdomain.NewOrderCreated("order-1", "cust-a", 100)),
		esv(1, orderdomain.NewOrderCreated("order-2", "cust-a", 200)),
		esv(2, orderdomain.NewOrderPaid("order-2", "cust-a")),
		esv(1, orderdomain.NewOrderCreated("order-3", "cust-b", 300)),
	}

	for _, e := range events {
		apply(t, proj, e)
	}

	assertCustomerA(t, ctx, store, 2)
	assertOrder2Paid(t, ctx, store)

	// Replay: reset the read model and re-apply the same stream versions.
	if err := store.Reset(ctx); err != nil {
		t.Fatalf("Reset() error = %v", err)
	}
	for _, e := range events {
		apply(t, proj, e)
	}

	assertCustomerA(t, ctx, store, 2)
	assertOrder2Paid(t, ctx, store)
}

func assertCustomerA(t *testing.T, ctx context.Context, store *SummaryStore, want int) {
	t.Helper()
	got, err := store.FindByCustomerID(ctx, "cust-a")
	if err != nil {
		t.Fatalf("FindByCustomerID() error = %v", err)
	}
	if len(got) != want {
		t.Fatalf("FindByCustomerID(cust-a) = %d rows, want %d", len(got), want)
	}
}

func assertOrder2Paid(t *testing.T, ctx context.Context, store *SummaryStore) {
	t.Helper()
	sm, err := store.FindByAggregateID(ctx, "order-2")
	if err != nil {
		t.Fatalf("FindByAggregateID() error = %v", err)
	}
	if sm.Status != "paid" || sm.Amount != 200 {
		t.Fatalf("order-2 summary = %+v, want status=paid amount=200", sm)
	}
}
