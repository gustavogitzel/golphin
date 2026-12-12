package postgres

import (
	"context"
	"regexp"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/storage"
	"github.com/pashagolub/pgxmock/v4"
)

const insertSQL = `INSERT INTO event_outbox (aggregate_type, aggregate_id, version, data, schema_id) VALUES ($1,$2,$3,$4,$5)`

func testRaw() eventstore.RawEventStreamVersion {
	return eventstore.RawEventStreamVersion{
		StreamID: golphin.AggregateKey{AggregateType: "order", AggregateID: "a-1"},
		Version:  golphin.Version(1),
		Schema:   "avro:order:1",
		Data:     []byte("data"),
	}
}

func noopAppendFunc(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID, raw eventstore.RawEventStreamVersion) error {
	return nil
}

func TestOutboxAppendMiddlewareOwnsTransaction(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta(insertSQL)).
		WithArgs("order", "a-1", int64(1), []byte("data"), "avro:order:1").
		WillReturnResult(pgxmock.NewResult("INSERT", 1))
	mock.ExpectCommit()

	mw := NewOutboxAppendMiddleware(mock, testTable)
	wrapped := mw(noopAppendFunc)

	err = wrapped(context.Background(), "store-1", nil, testRaw())
	if err != nil {
		t.Fatalf("middleware error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestOutboxAppendMiddlewareJoinsAmbientTransaction(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta(insertSQL)).
		WithArgs("order", "a-1", int64(1), []byte("data"), "avro:order:1").
		WillReturnResult(pgxmock.NewResult("INSERT", 1))
	mock.ExpectCommit()

	// Ambient transaction owned by someone else (e.g. a command handler).
	tx, err := mock.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx := storage.WithTx(context.Background(), tx)

	mw := NewOutboxAppendMiddleware(mock, testTable)
	wrapped := mw(noopAppendFunc)

	// No ExpectBegin for a second transaction: the middleware must JOIN, not open.
	if err := wrapped(ctx, "store-1", nil, testRaw()); err != nil {
		t.Fatalf("middleware error = %v", err)
	}

	// The ambient owner commits.
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestOutboxAppendMiddlewarePropagatesAppendError(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin()
	// Append fails → no INSERT, rollback.
	mock.ExpectRollback()

	mw := NewOutboxAppendMiddleware(mock, testTable)
	wrapped := mw(func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID, raw eventstore.RawEventStreamVersion) error {
		return errAppend
	})

	err = wrapped(context.Background(), "store-1", nil, testRaw())
	if err != errAppend {
		t.Fatalf("middleware error = %v, want errAppend", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

var errAppend = &appendError{}

type appendError struct{}

func (*appendError) Error() string { return "append failed" }
