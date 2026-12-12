package postgres

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/projection"
	"github.com/jackc/pgx/v5"
	"github.com/pashagolub/pgxmock/v4"
)

const testTable = "projection_checkpoint"

const getSQL = `SELECT last_global_id, updated_at FROM projection_checkpoint WHERE subscription_name = $1`

const setSQL = `INSERT INTO projection_checkpoint (subscription_name, last_global_id, updated_at) VALUES ($1, $2, $3) ON CONFLICT (subscription_name) DO UPDATE SET last_global_id = EXCLUDED.last_global_id, updated_at = EXCLUDED.updated_at`

func TestGetReturnsCheckpoint(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	now := time.Now().UTC()
	mock.ExpectQuery(regexp.QuoteMeta(getSQL)).WithArgs("order-summary").WillReturnRows(
		pgxmock.NewRows([]string{"last_global_id", "updated_at"}).AddRow(int64(42), now),
	)

	store := NewStore(mock, testTable)
	cp, err := store.Get(context.Background(), "order-summary")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if cp.LastGlobalID != 42 {
		t.Fatalf("Get() LastGlobalID = %d, want 42", cp.LastGlobalID)
	}
	if !cp.UpdatedAt.Equal(now) {
		t.Fatalf("Get() UpdatedAt = %v, want %v", cp.UpdatedAt, now)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestGetUnknownReturnsZeroCheckpoint(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(getSQL)).WithArgs("unknown").WillReturnError(pgx.ErrNoRows)

	store := NewStore(mock, testTable)
	cp, err := store.Get(context.Background(), "unknown")
	if err != nil {
		t.Fatalf("Get() error = %v, want nil (sentinel zero-value)", err)
	}
	if cp.LastGlobalID != 0 {
		t.Fatalf("Get() LastGlobalID = %d, want 0", cp.LastGlobalID)
	}
	if !cp.UpdatedAt.IsZero() {
		t.Fatalf("Get() UpdatedAt = %v, want zero", cp.UpdatedAt)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestSetUpserts(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	now := time.Now().UTC()
	mock.ExpectExec(regexp.QuoteMeta(setSQL)).
		WithArgs("order-summary", int64(10), now).
		WillReturnResult(pgxmock.NewResult("INSERT", 1))

	store := NewStore(mock, testTable)
	if err := store.Set(context.Background(), "order-summary", projection.Checkpoint{LastGlobalID: 10, UpdatedAt: now}); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestSetPropagatesError(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	wantErr := errors.New("connection lost")
	mock.ExpectExec(regexp.QuoteMeta(setSQL)).
		WithArgs("order-summary", int64(10), time.Time{}).
		WillReturnError(wantErr)

	store := NewStore(mock, testTable)
	err = store.Set(context.Background(), "order-summary", projection.Checkpoint{LastGlobalID: 10})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Set() error = %v, want %v", err, wantErr)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}
