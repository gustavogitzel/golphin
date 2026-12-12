package postgresql

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
	"github.com/pashagolub/pgxmock/v4"
)

func TestSaveSnapshotExecError(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO snapshot_table(snapshot_id, version, data, "schema", taken_on) VALUES($1,$2,$3,$4,$5) ON CONFLICT (snapshot_id, version) DO NOTHING`)).
		WithArgs("test:agg-1", int32(1), []byte("data"), "avro:test:1", testTime).
		WillReturnError(errors.New("insert failed"))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	err := repo.SaveSnapshot(context.Background(), testRaw())
	if err == nil || err.Error() != "insert failed" {
		t.Fatalf("SaveSnapshot() error = %v, want insert failed", err)
	}
}

func TestSaveSnapshotConcurrencyReadLatestError(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO snapshot_table(snapshot_id, version, data, "schema", taken_on) VALUES($1,$2,$3,$4,$5) ON CONFLICT (snapshot_id, version) DO NOTHING`)).
		WithArgs("test:agg-1", int32(1), []byte("data"), "avro:test:1", testTime).
		WillReturnResult(pgxmock.NewResult("INSERT", 0))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT COALESCE(MAX(version), 0) FROM snapshot_table WHERE snapshot_id = $1")).
		WithArgs("test:agg-1").
		WillReturnError(errors.New("latest failed"))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	err := repo.SaveSnapshot(context.Background(), testRaw())
	if err == nil || err.Error() != "latest failed" {
		t.Fatalf("SaveSnapshot() error = %v, want latest failed", err)
	}
}

func TestReadOneQueryError(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT snapshot_id, version, data, "schema", taken_on FROM snapshot_table WHERE snapshot_id = $1 ORDER BY version DESC LIMIT 1`)).
		WithArgs("test:agg-1").
		WillReturnError(errors.New("query failed"))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	_, err := repo.ReadLatestSnapshot(context.Background(), testSnapshotID())
	if err == nil || err.Error() != "query failed" {
		t.Fatalf("ReadLatestSnapshot() error = %v, want query failed", err)
	}
}

func TestReadOneMalformedSnapshotID(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT snapshot_id, version, data, "schema", taken_on FROM snapshot_table WHERE snapshot_id = $1 AND version = $2`)).
		WithArgs("test:agg-1", int32(1)).
		WillReturnRows(pgxmock.NewRows(snapshotColumns).AddRow("no-colon", int32(1), []byte("d"), "avro:test:1", testTime))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	_, err := repo.ReadSnapshot(context.Background(), testSnapshotID(), 1)
	var keyErr golphin.InvalidAggregateKeyError
	if !errors.As(err, &keyErr) {
		t.Fatalf("ReadSnapshot() error = %v, want InvalidAggregateKeyError", err)
	}
}

func TestReadLatestVersionError(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT COALESCE(MAX(version), 0) FROM snapshot_table WHERE snapshot_id = $1")).
		WithArgs("test:agg-1").
		WillReturnError(errors.New("query failed"))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	_, err := repo.ReadLatestVersion(context.Background(), testSnapshotID())
	if err == nil || err.Error() != "query failed" {
		t.Fatalf("ReadLatestVersion() error = %v, want query failed", err)
	}
}

func TestValidateSchemaWrongColumnType(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name FROM information_schema.tables WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name"}).AddRow(tableName))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name, column_name, is_nullable, udt_name FROM information_schema.columns WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name", "column_name", "is_nullable", "udt_name"}).
			AddRow(tableName, "id", "NO", "int4"))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	err := repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "column snapshot_table.id type must be int8, but it is int4 instead" {
		t.Fatalf("ValidateSchema() error = %v, want type mismatch", err)
	}
}

func TestValidateSchemaNullableColumn(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name FROM information_schema.tables WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name"}).AddRow(tableName))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name, column_name, is_nullable, udt_name FROM information_schema.columns WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name", "column_name", "is_nullable", "udt_name"}).
			AddRow(tableName, "id", "YES", "int8"))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	err := repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "column snapshot_table.id must be not null" {
		t.Fatalf("ValidateSchema() error = %v, want nullable column", err)
	}
}

func TestValidateSchemaMissingPrimaryKey(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	expectColumnsAndConstraints(mock,
		pgxmock.NewRows([]string{"table_name", "column_name", "constraint_name", "constraint_type"}).
			AddRow(tableName, "snapshot_id", "snapshot_table_key", "UNIQUE").
			AddRow(tableName, "version", "snapshot_table_key", "UNIQUE"))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	err := repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "primary key not found for column id from snapshot_table" {
		t.Fatalf("ValidateSchema() error = %v, want missing primary key", err)
	}
}

func TestValidateSchemaLatestVersionVersionInUnique(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	expectColumnsAndConstraints(mock,
		pgxmock.NewRows([]string{"table_name", "column_name", "constraint_name", "constraint_type"}).
			AddRow(tableName, "id", "snapshot_table_pkey", "PRIMARY KEY").
			AddRow(tableName, "snapshot_id", "snapshot_table_key", "UNIQUE").
			AddRow(tableName, "version", "snapshot_table_key", "UNIQUE"))

	repo := NewRepository(mock, tableName, snapshotstore.LatestVersion)
	err := repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "column version must not be part of unique index from snapshot_table" {
		t.Fatalf("ValidateSchema() error = %v, want version in unique index", err)
	}
}

func TestValidateSchemaLatestVersionOK(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	expectColumnsAndConstraints(mock,
		pgxmock.NewRows([]string{"table_name", "column_name", "constraint_name", "constraint_type"}).
			AddRow(tableName, "id", "snapshot_table_pkey", "PRIMARY KEY").
			AddRow(tableName, "snapshot_id", "snapshot_table_key", "UNIQUE"))

	repo := NewRepository(mock, tableName, snapshotstore.LatestVersion)
	if err := repo.ValidateSchema(context.Background()); err != nil {
		t.Fatalf("ValidateSchema() error = %v", err)
	}
}
