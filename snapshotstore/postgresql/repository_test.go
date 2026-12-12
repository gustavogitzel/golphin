package postgresql

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
	"github.com/pashagolub/pgxmock/v4"
)

const tableName = "snapshot_table"

var testTime = time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)

func testSnapshotID() golphin.AggregateKey {
	return golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"}
}

func testRaw() snapshotstore.RawAggregateSnapshot {
	return snapshotstore.RawAggregateSnapshot{
		SnapshotID: testSnapshotID(),
		Version:    golphin.Version(1),
		Schema:     "avro:test:1",
		Data:       []byte("data"),
		TakenOn:    testTime,
	}
}

var snapshotColumns = []string{"snapshot_id", "version", "data", "schema", "taken_on"}

func TestSaveSnapshotAllVersions(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO snapshot_table(snapshot_id, version, data, "schema", taken_on) VALUES($1,$2,$3,$4,$5) ON CONFLICT (snapshot_id, version) DO NOTHING`)).
		WithArgs("test:agg-1", int32(1), []byte("data"), "avro:test:1", testTime).
		WillReturnResult(pgxmock.NewResult("INSERT", 1))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	if err := repo.SaveSnapshot(context.Background(), testRaw()); err != nil {
		t.Fatalf("SaveSnapshot() error = %v", err)
	}
}

func TestSaveSnapshotLatestVersion(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO snapshot_table(snapshot_id, version, data, "schema", taken_on) VALUES($1,$2,$3,$4,$5) ON CONFLICT (snapshot_id) DO UPDATE SET version = EXCLUDED.version, data = EXCLUDED.data, "schema" = EXCLUDED."schema", taken_on = EXCLUDED.taken_on WHERE snapshot_table.version <= EXCLUDED.version`)).
		WithArgs("test:agg-1", int32(1), []byte("data"), "avro:test:1", testTime).
		WillReturnResult(pgxmock.NewResult("INSERT", 1))

	repo := NewRepository(mock, tableName, snapshotstore.LatestVersion)
	if err := repo.SaveSnapshot(context.Background(), testRaw()); err != nil {
		t.Fatalf("SaveSnapshot() error = %v", err)
	}
}

func TestSaveSnapshotConcurrency(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO snapshot_table(snapshot_id, version, data, "schema", taken_on) VALUES($1,$2,$3,$4,$5) ON CONFLICT (snapshot_id, version) DO NOTHING`)).
		WithArgs("test:agg-1", int32(1), []byte("data"), "avro:test:1", testTime).
		WillReturnResult(pgxmock.NewResult("INSERT", 0))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT COALESCE(MAX(version), 0) FROM snapshot_table WHERE snapshot_id = $1")).
		WithArgs("test:agg-1").
		WillReturnRows(pgxmock.NewRows([]string{"coalesce"}).AddRow(int32(5)))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	err = repo.SaveSnapshot(context.Background(), testRaw())

	var conc snapshotstore.SnapshotStoreOptimisticConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected SnapshotStoreOptimisticConcurrencyError, got %v", err)
	}
	if conc.CurrentVersion != 5 {
		t.Fatalf("CurrentVersion = %d, want 5", conc.CurrentVersion)
	}
}

func TestReadSnapshot(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT snapshot_id, version, data, "schema", taken_on FROM snapshot_table WHERE snapshot_id = $1 AND version = $2`)).
		WithArgs("test:agg-1", int32(1)).
		WillReturnRows(pgxmock.NewRows(snapshotColumns).AddRow("test:agg-1", int32(1), []byte("data"), "avro:test:1", testTime))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	got, err := repo.ReadSnapshot(context.Background(), testSnapshotID(), 1)
	if err != nil {
		t.Fatalf("ReadSnapshot() error = %v", err)
	}
	if got == nil || got.Version != 1 || string(got.Data) != "data" {
		t.Fatalf("ReadSnapshot() = %+v", got)
	}
}

func TestReadSnapshotNotFound(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT snapshot_id, version, data, "schema", taken_on FROM snapshot_table WHERE snapshot_id = $1 AND version = $2`)).
		WithArgs("test:agg-1", int32(1)).
		WillReturnRows(pgxmock.NewRows(snapshotColumns))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	got, err := repo.ReadSnapshot(context.Background(), testSnapshotID(), 1)
	if err != nil {
		t.Fatalf("ReadSnapshot() error = %v", err)
	}
	if got != nil {
		t.Fatal("ReadSnapshot() must return nil when absent")
	}
}

func TestReadLatestSnapshot(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT snapshot_id, version, data, "schema", taken_on FROM snapshot_table WHERE snapshot_id = $1 ORDER BY version DESC LIMIT 1`)).
		WithArgs("test:agg-1").
		WillReturnRows(pgxmock.NewRows(snapshotColumns).AddRow("test:agg-1", int32(3), []byte("d3"), "avro:test:1", testTime))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	got, err := repo.ReadLatestSnapshot(context.Background(), testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestSnapshot() error = %v", err)
	}
	if got == nil || got.Version != 3 {
		t.Fatalf("ReadLatestSnapshot() = %+v, want version 3", got)
	}
}

func TestReadLatestSnapshotAfterVersion(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT snapshot_id, version, data, "schema", taken_on FROM snapshot_table WHERE snapshot_id = $1 AND version > $2 ORDER BY version DESC LIMIT 1`)).
		WithArgs("test:agg-1", int32(1)).
		WillReturnRows(pgxmock.NewRows(snapshotColumns).AddRow("test:agg-1", int32(2), []byte("d2"), "avro:test:1", testTime))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	got, err := repo.ReadLatestSnapshotAfterVersion(context.Background(), testSnapshotID(), 1)
	if err != nil {
		t.Fatalf("ReadLatestSnapshotAfterVersion() error = %v", err)
	}
	if got == nil || got.Version != 2 {
		t.Fatalf("ReadLatestSnapshotAfterVersion() = %+v, want version 2", got)
	}
}

func TestReadLatestSnapshotUpToVersion(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT snapshot_id, version, data, "schema", taken_on FROM snapshot_table WHERE snapshot_id = $1 AND version <= $2 ORDER BY version DESC LIMIT 1`)).
		WithArgs("test:agg-1", int32(2)).
		WillReturnRows(pgxmock.NewRows(snapshotColumns).AddRow("test:agg-1", int32(2), []byte("d2"), "avro:test:1", testTime))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	got, err := repo.ReadLatestSnapshotUpToVersion(context.Background(), testSnapshotID(), 2)
	if err != nil {
		t.Fatalf("ReadLatestSnapshotUpToVersion() error = %v", err)
	}
	if got == nil || got.Version != 2 {
		t.Fatalf("ReadLatestSnapshotUpToVersion() = %+v, want version 2", got)
	}
}

func TestReadLatestVersion(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT COALESCE(MAX(version), 0) FROM snapshot_table WHERE snapshot_id = $1")).
		WithArgs("test:agg-1").
		WillReturnRows(pgxmock.NewRows([]string{"coalesce"}).AddRow(int32(4)))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	got, err := repo.ReadLatestVersion(context.Background(), testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if got != 4 {
		t.Fatalf("ReadLatestVersion() = %d, want 4", got)
	}
}

func TestRemoveSnapshot(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta("DELETE FROM snapshot_table WHERE snapshot_id = $1 AND version = $2")).
		WithArgs("test:agg-1", int32(1)).
		WillReturnResult(pgxmock.NewResult("DELETE", 1))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	if err := repo.RemoveSnapshot(context.Background(), testSnapshotID(), 1); err != nil {
		t.Fatalf("RemoveSnapshot() error = %v", err)
	}
}

func TestRemoveSnapshots(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta("DELETE FROM snapshot_table WHERE snapshot_id = $1")).
		WithArgs("test:agg-1").
		WillReturnResult(pgxmock.NewResult("DELETE", 2))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	if err := repo.RemoveSnapshots(context.Background(), testSnapshotID()); err != nil {
		t.Fatalf("RemoveSnapshots() error = %v", err)
	}
}

func TestValidateSchemaAllVersions(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	expectColumns(mock, snapshotstore.AllVersions)

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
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

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	err = repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "table snapshot_table does not exist" {
		t.Fatalf("ValidateSchema() error = %v, want table missing", err)
	}
}

func TestValidateSchemaMissingUniqueIndex(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	expectColumnsAndConstraints(mock,
		pgxmock.NewRows([]string{"table_name", "column_name", "constraint_name", "constraint_type"}).
			AddRow(tableName, "id", "snapshot_table_pkey", "PRIMARY KEY").
			AddRow(tableName, "snapshot_id", "snapshot_table_key", "UNIQUE"))

	repo := NewRepository(mock, tableName, snapshotstore.AllVersions)
	err = repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "unique index not found for columns snapshot_id and version from snapshot_table" {
		t.Fatalf("ValidateSchema() error = %v, want missing unique index", err)
	}
}

// expectColumns primes a mock with a valid table + all 6 columns, then valid
// constraints for the given mode, then the validation query.
func expectColumns(mock pgxmock.PgxPoolIface, mode snapshotstore.SnapshotPersistenceMode) {
	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name FROM information_schema.tables WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name"}).AddRow(tableName))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name, column_name, is_nullable, udt_name FROM information_schema.columns WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name", "column_name", "is_nullable", "udt_name"}).
			AddRow(tableName, "id", "NO", "int8").
			AddRow(tableName, "snapshot_id", "NO", "text").
			AddRow(tableName, "version", "NO", "int4").
			AddRow(tableName, "data", "NO", "bytea").
			AddRow(tableName, "schema", "NO", "text").
			AddRow(tableName, "taken_on", "NO", "timestamptz"))

	constraints := pgxmock.NewRows([]string{"table_name", "column_name", "constraint_name", "constraint_type"}).
		AddRow(tableName, "id", "snapshot_table_pkey", "PRIMARY KEY").
		AddRow(tableName, "snapshot_id", "snapshot_table_key", "UNIQUE")
	if mode == snapshotstore.AllVersions {
		constraints.AddRow(tableName, "version", "snapshot_table_key", "UNIQUE")
	}

	expectConstraintsAndQuery(mock, constraints)
}

func expectColumnsAndConstraints(mock pgxmock.PgxPoolIface, constraints *pgxmock.Rows) {
	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name FROM information_schema.tables WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name"}).AddRow(tableName))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name, column_name, is_nullable, udt_name FROM information_schema.columns WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name", "column_name", "is_nullable", "udt_name"}).
			AddRow(tableName, "id", "NO", "int8").
			AddRow(tableName, "snapshot_id", "NO", "text").
			AddRow(tableName, "version", "NO", "int4").
			AddRow(tableName, "data", "NO", "bytea").
			AddRow(tableName, "schema", "NO", "text").
			AddRow(tableName, "taken_on", "NO", "timestamptz"))

	expectConstraintsAndQuery(mock, constraints)
}

func expectConstraintsAndQuery(mock pgxmock.PgxPoolIface, constraints *pgxmock.Rows) {
	mock.ExpectQuery(regexp.QuoteMeta("SELECT tco.table_name, kcu.column_name, tco.constraint_name, tco.constraint_type FROM information_schema.table_constraints tco JOIN information_schema.key_column_usage kcu ON kcu.constraint_name = tco.constraint_name AND kcu.constraint_schema = tco.constraint_schema WHERE tco.table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(constraints)

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, snapshot_id, version, data, "schema", taken_on FROM snapshot_table WHERE snapshot_id = $1 AND version = $2`)).
		WithArgs("<<validating_schema>>", int32(-1)).
		WillReturnRows(pgxmock.NewRows([]string{"id", "snapshot_id", "version", "data", "schema", "taken_on"}))
}
