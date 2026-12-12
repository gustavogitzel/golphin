package postgres

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/relay"
	"github.com/pashagolub/pgxmock/v4"
)

const testTable = "event_outbox"

const selectSQL = `SELECT id, aggregate_type, aggregate_id, version, data, schema_id, created_at FROM event_outbox WHERE created_tx < pg_snapshot_xmin(pg_current_snapshot()) ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`

const deleteSQL = `DELETE FROM event_outbox WHERE id = ANY($1)`

func outboxRows() *pgxmock.Rows {
	return pgxmock.NewRows([]string{"id", "aggregate_type", "aggregate_id", "version", "data", "schema_id", "created_at"})
}

func TestReadBatchProcessesAndDeletes(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(selectSQL)).WithArgs(100).WillReturnRows(
		outboxRows().
			AddRow(int64(1), "order", "a", int64(1), []byte("data-a"), "avro:order:1", time.Time{}).
			AddRow(int64(2), "order", "b", int64(2), []byte("data-b"), "avro:order:1", time.Time{}),
	)
	mock.ExpectExec(regexp.QuoteMeta(deleteSQL)).WithArgs([]int64{1, 2}).WillReturnResult(pgxmock.NewResult("DELETE", 2))
	mock.ExpectCommit()

	store := NewStore(mock, testTable)

	var got []relay.OutboxEntry
	n, err := store.ReadBatch(context.Background(), 100, func(_ context.Context, batch []relay.OutboxEntry) error {
		got = append(got, batch...)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadBatch() error = %v", err)
	}
	if n != 2 {
		t.Fatalf("ReadBatch() n = %d, want 2", n)
	}
	if len(got) != 2 {
		t.Fatalf("handle entries = %d, want 2", len(got))
	}
	if got[0].AggregateKey.AggregateID != "a" || got[1].AggregateKey.AggregateID != "b" {
		t.Fatalf("order = %v, want [a b]", []string{got[0].AggregateKey.AggregateID, got[1].AggregateKey.AggregateID})
	}
	if got[0].Version.ToInt64() != 1 || got[0].SchemaID != "avro:order:1" {
		t.Fatalf("entry scan mismatch: %+v", got[0])
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestReadBatchRollsBackOnHandlerError(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(selectSQL)).WithArgs(100).WillReturnRows(
		outboxRows().AddRow(int64(1), "order", "a", int64(1), []byte("data-a"), "avro:order:1", time.Time{}),
	)
	// No DELETE expectation: on handler error the entries stay (rollback).
	mock.ExpectRollback()

	store := NewStore(mock, testTable)

	wantErr := errors.New("publish failed")
	n, err := store.ReadBatch(context.Background(), 100, func(context.Context, []relay.OutboxEntry) error {
		return wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("ReadBatch() error = %v, want %v", err, wantErr)
	}
	if n != 0 {
		t.Fatalf("ReadBatch() n = %d, want 0", n)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestReadBatchEmptyCommits(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(selectSQL)).WithArgs(100).WillReturnRows(outboxRows())
	mock.ExpectCommit()

	store := NewStore(mock, testTable)

	n, err := store.ReadBatch(context.Background(), 100, func(context.Context, []relay.OutboxEntry) error {
		t.Fatal("handle should not be called when outbox is empty")
		return nil
	})
	if err != nil {
		t.Fatalf("ReadBatch() error = %v", err)
	}
	if n != 0 {
		t.Fatalf("ReadBatch() n = %d, want 0", n)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}
