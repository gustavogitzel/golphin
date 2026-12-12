package projection

import (
	"context"
	"regexp"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/pashagolub/pgxmock/v4"
)

const upsertSQL = `INSERT INTO order_summary (aggregate_id, customer_id, amount, status, last_version) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (aggregate_id) DO UPDATE SET customer_id = EXCLUDED.customer_id, amount = EXCLUDED.amount, status = EXCLUDED.status, last_version = EXCLUDED.last_version WHERE order_summary.last_version < EXCLUDED.last_version`

const findByCustomerSQL = `SELECT aggregate_id, customer_id, amount, status, last_version FROM order_summary WHERE customer_id = $1 ORDER BY aggregate_id`

const findByAggregateSQL = `SELECT aggregate_id, customer_id, amount, status, last_version FROM order_summary WHERE aggregate_id = $1`

const resetSQL = `DELETE FROM order_summary`

func summaryRows() *pgxmock.Rows {
	return pgxmock.NewRows([]string{"aggregate_id", "customer_id", "amount", "status", "last_version"})
}

func TestSummaryStoreUpsert(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta(upsertSQL)).
		WithArgs("order-1", "cust-a", 100, "created", int64(1)).
		WillReturnResult(pgxmock.NewResult("INSERT", 1))

	store := NewSummaryStore(mock)
	if err := store.Upsert(context.Background(), Summary{AggregateID: "order-1", CustomerID: "cust-a", Amount: 100, Status: "created", LastVersion: 1}); err != nil {
		t.Fatalf("Upsert() error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestSummaryStoreFindByCustomerID(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(findByCustomerSQL)).WithArgs("cust-a").WillReturnRows(
		summaryRows().
			AddRow("order-1", "cust-a", 100, "created", int64(1)).
			AddRow("order-2", "cust-a", 200, "paid", int64(2)),
	)

	store := NewSummaryStore(mock)
	got, err := store.FindByCustomerID(context.Background(), "cust-a")
	if err != nil {
		t.Fatalf("FindByCustomerID() error = %v", err)
	}
	if len(got) != 2 || got[0].AggregateID != "order-1" || got[1].AggregateID != "order-2" {
		t.Fatalf("FindByCustomerID() = %+v, want 2 rows in order", got)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestSummaryStoreFindByAggregateIDUnknownReturnsZero(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(findByAggregateSQL)).WithArgs("missing").WillReturnError(pgx.ErrNoRows)

	store := NewSummaryStore(mock)
	got, err := store.FindByAggregateID(context.Background(), "missing")
	if err != nil {
		t.Fatalf("FindByAggregateID() error = %v", err)
	}
	if got != (Summary{}) {
		t.Fatalf("FindByAggregateID() = %+v, want zero-value", got)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestSummaryStoreReset(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta(resetSQL)).WillReturnResult(pgxmock.NewResult("DELETE", 3))

	store := NewSummaryStore(mock)
	if err := store.Reset(context.Background()); err != nil {
		t.Fatalf("Reset() error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}
