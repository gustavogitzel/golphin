package postgresql

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pashagolub/pgxmock/v4"
)

const tableName = "event_stream_table"

var testTime = time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)

func testStreamID() golphin.AggregateKey {
	return golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"}
}

func testRaw() eventstore.RawEventStreamVersion {
	return eventstore.RawEventStreamVersion{
		StreamID:             testStreamID(),
		Version:              golphin.Version(1),
		Schema:               "avro:test:1",
		Data:                 []byte("data"),
		TotalEvents:          2,
		FirstEventOccurredOn: testTime,
		LastEventOccurredOn:  testTime,
	}
}

var rawColumns = []string{"stream_id", "version", "data", "schema", "first_event_occurred_on", "last_event_occurred_on", "total_events"}

func TestAppendToStream(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO event_stream_table(stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events) VALUES($1,$2,$3,$4,$5,$6,$7)`)).
		WithArgs("test:agg-1", int32(1), []byte("data"), "avro:test:1", testTime, testTime, int32(2)).
		WillReturnResult(pgxmock.NewResult("INSERT", 1))

	repo := NewRepository(mock, tableName)
	if err := repo.AppendToStream(context.Background(), testRaw()); err != nil {
		t.Fatalf("AppendToStream() error = %v", err)
	}
}

func TestAppendToStreamConcurrency(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO event_stream_table(stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events) VALUES($1,$2,$3,$4,$5,$6,$7)`)).
		WithArgs("test:agg-1", int32(1), []byte("data"), "avro:test:1", testTime, testTime, int32(2)).
		WillReturnError(&pgconn.PgError{Code: "23505", Message: "duplicate key value violates unique constraint"})

	mock.ExpectQuery(regexp.QuoteMeta("SELECT COALESCE(MAX(version), 0) FROM event_stream_table WHERE stream_id = $1")).
		WithArgs("test:agg-1").
		WillReturnRows(pgxmock.NewRows([]string{"coalesce"}).AddRow(int32(5)))

	repo := NewRepository(mock, tableName)
	err = repo.AppendToStream(context.Background(), testRaw())

	var conc eventstore.EventStoreOptimisticConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected EventStoreOptimisticConcurrencyError, got %v", err)
	}
	if conc.CurrentVersion != 5 {
		t.Fatalf("CurrentVersion = %d, want 5", conc.CurrentVersion)
	}
	if conc.StreamID != testStreamID() {
		t.Fatalf("StreamID = %v, want %v", conc.StreamID, testStreamID())
	}
}

func TestReadLatestVersion(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT COALESCE(MAX(version), 0) FROM event_stream_table WHERE stream_id = $1")).
		WithArgs("test:agg-1").
		WillReturnRows(pgxmock.NewRows([]string{"coalesce"}).AddRow(int32(3)))

	repo := NewRepository(mock, tableName)
	got, err := repo.ReadLatestVersion(context.Background(), testStreamID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if got != 3 {
		t.Fatalf("ReadLatestVersion() = %d, want 3", got)
	}
}

func TestReadStream(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events FROM event_stream_table WHERE stream_id = $1 ORDER BY version`)).
		WithArgs("test:agg-1").
		WillReturnRows(pgxmock.NewRows(rawColumns).
			AddRow("test:agg-1", int32(1), []byte("d1"), "avro:test:1", testTime, testTime, int32(1)).
			AddRow("test:agg-1", int32(2), []byte("d2"), "avro:test:1", testTime, testTime, int32(1)))

	repo := NewRepository(mock, tableName)
	got, err := repo.ReadStream(context.Background(), testStreamID())
	if err != nil {
		t.Fatalf("ReadStream() error = %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("ReadStream() = %d rows, want 2", len(got))
	}
	if got[0].Version != 1 || got[1].Version != 2 {
		t.Fatalf("ReadStream() versions = %d, %d; want 1, 2", got[0].Version, got[1].Version)
	}
	if string(got[0].Data) != "d1" || string(got[1].Data) != "d2" {
		t.Fatalf("ReadStream() data = %q, %q; want d1, d2", got[0].Data, got[1].Data)
	}
	if got[0].StreamID != testStreamID() {
		t.Fatalf("ReadStream() streamId = %v, want %v", got[0].StreamID, testStreamID())
	}
}

func TestReadStreamAfterVersion(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events FROM event_stream_table WHERE stream_id = $1 AND version > $2 ORDER BY version`)).
		WithArgs("test:agg-1", int32(1)).
		WillReturnRows(pgxmock.NewRows(rawColumns).
			AddRow("test:agg-1", int32(2), []byte("d2"), "avro:test:1", testTime, testTime, int32(1)))

	repo := NewRepository(mock, tableName)
	got, err := repo.ReadStreamAfterVersion(context.Background(), testStreamID(), 1)
	if err != nil {
		t.Fatalf("ReadStreamAfterVersion() error = %v", err)
	}
	if len(got) != 1 || got[0].Version != 2 {
		t.Fatalf("ReadStreamAfterVersion() = %v, want single version 2", got)
	}
}

func TestReadStreamUpToVersion(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events FROM event_stream_table WHERE stream_id = $1 AND version <= $2 ORDER BY version`)).
		WithArgs("test:agg-1", int32(2)).
		WillReturnRows(pgxmock.NewRows(rawColumns).
			AddRow("test:agg-1", int32(1), []byte("d1"), "avro:test:1", testTime, testTime, int32(1)))

	repo := NewRepository(mock, tableName)
	got, err := repo.ReadStreamUpToVersion(context.Background(), testStreamID(), 2)
	if err != nil {
		t.Fatalf("ReadStreamUpToVersion() error = %v", err)
	}
	if len(got) != 1 || got[0].Version != 1 {
		t.Fatalf("ReadStreamUpToVersion() = %v, want single version 1", got)
	}
}

func TestReadStreamRange(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events FROM event_stream_table WHERE stream_id = $1 AND version >= $2 AND version <= $3 ORDER BY version`)).
		WithArgs("test:agg-1", int32(2), int32(3)).
		WillReturnRows(pgxmock.NewRows(rawColumns).
			AddRow("test:agg-1", int32(2), []byte("d2"), "avro:test:1", testTime, testTime, int32(1)).
			AddRow("test:agg-1", int32(3), []byte("d3"), "avro:test:1", testTime, testTime, int32(1)))

	repo := NewRepository(mock, tableName)
	rng := golphin.NewVersionRange(2, 3)
	got, err := repo.ReadStreamRange(context.Background(), testStreamID(), rng)
	if err != nil {
		t.Fatalf("ReadStreamRange() error = %v", err)
	}
	if len(got) != 2 || got[0].Version != 2 || got[1].Version != 3 {
		t.Fatalf("ReadStreamRange() = %v, want versions 2 and 3", got)
	}
}

func TestValidateSchema(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name FROM information_schema.tables WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name"}).AddRow(tableName))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name, column_name, is_nullable, udt_name FROM information_schema.columns WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name", "column_name", "is_nullable", "udt_name"}).
			AddRow(tableName, "id", "NO", "int8").
			AddRow(tableName, "stream_id", "NO", "text").
			AddRow(tableName, "schema", "NO", "text").
			AddRow(tableName, "version", "NO", "int4").
			AddRow(tableName, "data", "NO", "bytea").
			AddRow(tableName, "first_event_occurred_on", "NO", "timestamptz").
			AddRow(tableName, "last_event_occurred_on", "NO", "timestamptz").
			AddRow(tableName, "total_events", "NO", "int4"))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT tco.table_name, kcu.column_name, tco.constraint_name, tco.constraint_type FROM information_schema.table_constraints tco JOIN information_schema.key_column_usage kcu ON kcu.constraint_name = tco.constraint_name AND kcu.constraint_schema = tco.constraint_schema WHERE tco.table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name", "column_name", "constraint_name", "constraint_type"}).
			AddRow(tableName, "id", "event_stream_table_pkey", "PRIMARY KEY").
			AddRow(tableName, "stream_id", "event_stream_table_stream_version_key", "UNIQUE").
			AddRow(tableName, "version", "event_stream_table_stream_version_key", "UNIQUE"))

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events FROM event_stream_table WHERE stream_id = $1 AND version = $2`)).
		WithArgs("<<validating_schema>>", int32(-1)).
		WillReturnRows(pgxmock.NewRows([]string{"id", "stream_id", "version", "data", "schema", "first_event_occurred_on", "last_event_occurred_on", "total_events"}))

	repo := NewRepository(mock, tableName)
	if err := repo.ValidateSchema(context.Background()); err != nil {
		t.Fatalf("ValidateSchema() error = %v", err)
	}
}

func TestValidateSchemaTableMissing(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name FROM information_schema.tables WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name"}))

	repo := NewRepository(mock, tableName)
	err = repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "table event_stream_table does not exist" {
		t.Fatalf("ValidateSchema() error = %v, want table missing", err)
	}
}

func TestValidateSchemaWrongColumnType(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name FROM information_schema.tables WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name"}).AddRow(tableName))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name, column_name, is_nullable, udt_name FROM information_schema.columns WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name", "column_name", "is_nullable", "udt_name"}).
			AddRow(tableName, "id", "NO", "int4"))

	repo := NewRepository(mock, tableName)
	err = repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "column event_stream_table.id type must be int8, but it is int4 instead" {
		t.Fatalf("ValidateSchema() error = %v, want column type mismatch", err)
	}
}

func TestValidateSchemaMissingPrimaryKey(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	expectColumns(mock)
	mock.ExpectQuery(regexp.QuoteMeta("SELECT tco.table_name, kcu.column_name, tco.constraint_name, tco.constraint_type FROM information_schema.table_constraints tco JOIN information_schema.key_column_usage kcu ON kcu.constraint_name = tco.constraint_name AND kcu.constraint_schema = tco.constraint_schema WHERE tco.table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name", "column_name", "constraint_name", "constraint_type"}).
			AddRow(tableName, "stream_id", "event_stream_table_stream_version_key", "UNIQUE").
			AddRow(tableName, "version", "event_stream_table_stream_version_key", "UNIQUE"))

	repo := NewRepository(mock, tableName)
	err = repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "primary key not found for column id from event_stream_table" {
		t.Fatalf("ValidateSchema() error = %v, want missing primary key", err)
	}
}

func TestValidateSchemaMissingUniqueIndex(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	expectColumns(mock)
	mock.ExpectQuery(regexp.QuoteMeta("SELECT tco.table_name, kcu.column_name, tco.constraint_name, tco.constraint_type FROM information_schema.table_constraints tco JOIN information_schema.key_column_usage kcu ON kcu.constraint_name = tco.constraint_name AND kcu.constraint_schema = tco.constraint_schema WHERE tco.table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name", "column_name", "constraint_name", "constraint_type"}).
			AddRow(tableName, "id", "event_stream_table_pkey", "PRIMARY KEY").
			AddRow(tableName, "stream_id", "event_stream_table_stream_version_key", "UNIQUE"))

	repo := NewRepository(mock, tableName)
	err = repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "unique index not found for columns stream_id and version from event_stream_table" {
		t.Fatalf("ValidateSchema() error = %v, want missing unique index", err)
	}
}

// expectColumns primes a mock with a valid table + all 8 columns.
func expectColumns(mock pgxmock.PgxPoolIface) {
	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name FROM information_schema.tables WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name"}).AddRow(tableName))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name, column_name, is_nullable, udt_name FROM information_schema.columns WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name", "column_name", "is_nullable", "udt_name"}).
			AddRow(tableName, "id", "NO", "int8").
			AddRow(tableName, "stream_id", "NO", "text").
			AddRow(tableName, "schema", "NO", "text").
			AddRow(tableName, "version", "NO", "int4").
			AddRow(tableName, "data", "NO", "bytea").
			AddRow(tableName, "first_event_occurred_on", "NO", "timestamptz").
			AddRow(tableName, "last_event_occurred_on", "NO", "timestamptz").
			AddRow(tableName, "total_events", "NO", "int4"))
}
