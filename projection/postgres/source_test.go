package postgres

import (
	"context"
	"regexp"
	"testing"

	"github.com/pashagolub/pgxmock/v4"
)

const testEventTable = "order_event_stream"

const readAfterSQL = `SELECT id, stream_id, version, data, "schema" FROM order_event_stream WHERE id > $1 AND created_tx < pg_snapshot_xmin(pg_current_snapshot()) ORDER BY id LIMIT $2`

const headSQL = `SELECT COALESCE(max(id), 0) FROM order_event_stream`

func TestSourceReadAfterScansRecordsInOrder(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(readAfterSQL)).WithArgs(int64(0), 100).WillReturnRows(
		pgxmock.NewRows([]string{"id", "stream_id", "version", "data", "schema"}).
			AddRow(int64(1), "order:a", int32(1), []byte("data-a"), "avro:order:1").
			AddRow(int64(2), "order:b", int32(2), []byte("data-b"), "avro:order:1"),
	)

	src := NewSource(mock, testEventTable)
	records, err := src.ReadAfter(context.Background(), 0, 100)
	if err != nil {
		t.Fatalf("ReadAfter() error = %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("records = %d, want 2", len(records))
	}

	got := records[0]
	if got.GlobalID != 1 || got.AggregateKey.AggregateType != "order" || got.AggregateKey.AggregateID != "a" {
		t.Fatalf("record[0] = %+v, want global 1, order:a", got)
	}
	if got.Version.ToInt64() != 1 || got.SchemaID != "avro:order:1" || string(got.Data) != "data-a" {
		t.Fatalf("record[0] scan mismatch: %+v", got)
	}
	if records[1].AggregateKey.AggregateID != "b" {
		t.Fatalf("record[1] AggregateID = %q, want b", records[1].AggregateKey.AggregateID)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestSourceReadAfterEmpty(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(readAfterSQL)).WithArgs(int64(5), 100).WillReturnRows(
		pgxmock.NewRows([]string{"id", "stream_id", "version", "data", "schema"}),
	)

	src := NewSource(mock, testEventTable)
	records, err := src.ReadAfter(context.Background(), 5, 100)
	if err != nil {
		t.Fatalf("ReadAfter() error = %v", err)
	}
	if len(records) != 0 {
		t.Fatalf("records = %d, want 0", len(records))
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestSourceHead(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(headSQL)).WillReturnRows(
		pgxmock.NewRows([]string{"coalesce"}).AddRow(int64(42)),
	)

	src := NewSource(mock, testEventTable)
	head, err := src.Head(context.Background())
	if err != nil {
		t.Fatalf("Head() error = %v", err)
	}
	if head != 42 {
		t.Fatalf("Head() = %d, want 42", head)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}
