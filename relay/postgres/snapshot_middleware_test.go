package postgres

import (
	"context"
	"regexp"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
	"github.com/gustavogitzel/golphin/storage"
	"github.com/pashagolub/pgxmock/v4"
)

const snapshotInsertSQL = `INSERT INTO snapshot_outbox (aggregate_type, aggregate_id, version, data, schema_id) VALUES ($1,$2,$3,$4,$5)`

func testSnapshotRaw() snapshotstore.RawAggregateSnapshot {
	return snapshotstore.RawAggregateSnapshot{
		SnapshotID: golphin.AggregateKey{AggregateType: "order", AggregateID: "a-1"},
		Version:    golphin.Version(3),
		Schema:     "avro:order:1",
		Data:       []byte("data"),
	}
}

func noopSaveFunc(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID, raw snapshotstore.RawAggregateSnapshot) error {
	return nil
}

func TestSnapshotOutboxMiddlewareOwnsTransaction(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta(snapshotInsertSQL)).
		WithArgs("order", "a-1", int64(3), []byte("data"), "avro:order:1").
		WillReturnResult(pgxmock.NewResult("INSERT", 1))
	mock.ExpectCommit()

	mw := NewSnapshotOutboxAppendMiddleware(mock, "snapshot_outbox")
	wrapped := mw(noopSaveFunc)

	if err := wrapped(context.Background(), "store-1", nil, testSnapshotRaw()); err != nil {
		t.Fatalf("middleware error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestSnapshotOutboxMiddlewareJoinsAmbientTransaction(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta(snapshotInsertSQL)).
		WithArgs("order", "a-1", int64(3), []byte("data"), "avro:order:1").
		WillReturnResult(pgxmock.NewResult("INSERT", 1))
	mock.ExpectCommit()

	tx, err := mock.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx := storage.WithTx(context.Background(), tx)

	mw := NewSnapshotOutboxAppendMiddleware(mock, "snapshot_outbox")
	wrapped := mw(noopSaveFunc)

	if err := wrapped(ctx, "store-1", nil, testSnapshotRaw()); err != nil {
		t.Fatalf("middleware error = %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestSnapshotOutboxMiddlewarePropagatesSaveError(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin()
	mock.ExpectRollback()

	mw := NewSnapshotOutboxAppendMiddleware(mock, "snapshot_outbox")
	wrapped := mw(func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID, raw snapshotstore.RawAggregateSnapshot) error {
		return errAppend
	})

	err = wrapped(context.Background(), "store-1", nil, testSnapshotRaw())
	if err != errAppend {
		t.Fatalf("middleware error = %v, want errAppend", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}
