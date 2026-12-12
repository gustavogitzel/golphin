package postgresql

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pashagolub/pgxmock/v4"
)

func TestAppendToStreamQueryError(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO event_stream_table(stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events) VALUES($1,$2,$3,$4,$5,$6,$7)`)).
		WithArgs("test:agg-1", int32(1), []byte("data"), "avro:test:1", testTime, testTime, int32(2)).
		WillReturnError(errors.New("insert failed"))

	repo := NewRepository(mock, tableName)
	err = repo.AppendToStream(context.Background(), testRaw())
	if err == nil || err.Error() != "insert failed" {
		t.Fatalf("AppendToStream() error = %v, want insert failed", err)
	}
}

func TestAppendToStreamConcurrencyReadLatestError(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO event_stream_table(stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events) VALUES($1,$2,$3,$4,$5,$6,$7)`)).
		WithArgs("test:agg-1", int32(1), []byte("data"), "avro:test:1", testTime, testTime, int32(2)).
		WillReturnError(&pgconn.PgError{Code: "23505"})

	mock.ExpectQuery(regexp.QuoteMeta("SELECT COALESCE(MAX(version), 0) FROM event_stream_table WHERE stream_id = $1")).
		WithArgs("test:agg-1").
		WillReturnError(errors.New("latest failed"))

	repo := NewRepository(mock, tableName)
	err = repo.AppendToStream(context.Background(), testRaw())
	if err == nil || err.Error() != "latest failed" {
		t.Fatalf("AppendToStream() error = %v, want latest failed", err)
	}
}

func TestReadLatestVersionQueryError(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT COALESCE(MAX(version), 0) FROM event_stream_table WHERE stream_id = $1")).
		WithArgs("test:agg-1").
		WillReturnError(errors.New("query failed"))

	repo := NewRepository(mock, tableName)
	_, err = repo.ReadLatestVersion(context.Background(), testStreamID())
	if err == nil || err.Error() != "query failed" {
		t.Fatalf("ReadLatestVersion() error = %v, want query failed", err)
	}
}

func TestReadStreamQueryError(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events FROM event_stream_table WHERE stream_id = $1 ORDER BY version`)).
		WithArgs("test:agg-1").
		WillReturnError(errors.New("read failed"))

	repo := NewRepository(mock, tableName)
	_, err = repo.ReadStream(context.Background(), testStreamID())
	if err == nil || err.Error() != "read failed" {
		t.Fatalf("ReadStream() error = %v, want read failed", err)
	}
}

func TestReadStreamMalformedStreamID(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events FROM event_stream_table WHERE stream_id = $1 ORDER BY version`)).
		WithArgs("test:agg-1").
		WillReturnRows(pgxmock.NewRows(rawColumns).
			AddRow("no-colon-separator", int32(1), []byte("d1"), "avro:test:1", testTime, testTime, int32(1)))

	repo := NewRepository(mock, tableName)
	_, err = repo.ReadStream(context.Background(), testStreamID())
	var keyErr golphin.InvalidAggregateKeyError
	if !errors.As(err, &keyErr) {
		t.Fatalf("ReadStream() error = %v, want InvalidAggregateKeyError", err)
	}
}

func TestValidateSchemaColumnMissing(t *testing.T) {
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
			AddRow(tableName, "id", "NO", "int8"))

	repo := NewRepository(mock, tableName)
	err = repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "column event_stream_table.stream_id does not exist" {
		t.Fatalf("ValidateSchema() error = %v, want missing column", err)
	}
}

func TestValidateSchemaNullableColumn(t *testing.T) {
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
			AddRow(tableName, "id", "YES", "int8"))

	repo := NewRepository(mock, tableName)
	err = repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "column event_stream_table.id must be not null" {
		t.Fatalf("ValidateSchema() error = %v, want nullable column", err)
	}
}

func TestValidateSchemaRetrieveColumnsError(t *testing.T) {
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
		WillReturnError(errors.New("columns failed"))

	repo := NewRepository(mock, tableName)
	err = repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "columns failed" {
		t.Fatalf("ValidateSchema() error = %v, want columns failed", err)
	}
}

func TestValidateSchemaRetrieveConstraintsError(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	expectColumns(mock)
	mock.ExpectQuery(regexp.QuoteMeta("SELECT tco.table_name, kcu.column_name, tco.constraint_name, tco.constraint_type FROM information_schema.table_constraints tco JOIN information_schema.key_column_usage kcu ON kcu.constraint_name = tco.constraint_name AND kcu.constraint_schema = tco.constraint_schema WHERE tco.table_name = $1")).
		WithArgs(tableName).
		WillReturnError(errors.New("constraints failed"))

	repo := NewRepository(mock, tableName)
	err = repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "constraints failed" {
		t.Fatalf("ValidateSchema() error = %v, want constraints failed", err)
	}
}

func TestValidateSchemaQueryError(t *testing.T) {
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
			AddRow(tableName, "stream_id", "event_stream_table_stream_version_key", "UNIQUE").
			AddRow(tableName, "version", "event_stream_table_stream_version_key", "UNIQUE"))

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events FROM event_stream_table WHERE stream_id = $1 AND version = $2`)).
		WithArgs("<<validating_schema>>", int32(-1)).
		WillReturnError(errors.New("query failed"))

	repo := NewRepository(mock, tableName)
	err = repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "query failed" {
		t.Fatalf("ValidateSchema() error = %v, want query failed", err)
	}
}

func TestNewRepositoryCompiles(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	repo := NewRepository(mock, tableName)
	var _ eventstore.EventStreamRepository = repo
}
