package postgresql

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pashagolub/pgxmock/v4"
)

const tableName = "schema_table"

func testID() schemastore.SchemaID {
	return schemastore.SchemaID{
		Encoding:   serialization.JSON,
		Provider:   serialization.JACKSON,
		SchemaType: "event",
	}
}

func TestGetFound(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT schema_definition FROM schema_table WHERE schema_id = $1 AND schema_version = $2")).
		WithArgs("json:jackson:event", "1").
		WillReturnRows(pgxmock.NewRows([]string{"schema_definition"}).AddRow("stored-def"))

	repo := NewRepository(mock, tableName)
	got, err := repo.Get(context.Background(), testID(), "1")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != "stored-def" {
		t.Fatalf("Get() = %q, want %q", got, "stored-def")
	}
}

func TestGetNotFound(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT schema_definition FROM schema_table WHERE schema_id = $1 AND schema_version = $2")).
		WithArgs("json:jackson:event", "1").
		WillReturnRows(pgxmock.NewRows([]string{"schema_definition"}))

	repo := NewRepository(mock, tableName)
	got, err := repo.Get(context.Background(), testID(), "1")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != "" {
		t.Fatalf("Get() = %q, want empty", got)
	}
}

func TestSave(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO schema_table(schema_id, schema_version, schema_definition) VALUES($1, $2, $3)")).
		WithArgs("json:jackson:event", "1", "def").
		WillReturnResult(pgxmock.NewResult("INSERT", 1))

	repo := NewRepository(mock, tableName)
	if err := repo.Save(context.Background(), testID(), "1", "def"); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
}

func TestSaveConcurrency(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO schema_table(schema_id, schema_version, schema_definition) VALUES($1, $2, $3)")).
		WithArgs("json:jackson:event", "1", "def").
		WillReturnError(&pgconn.PgError{Code: "23505", Message: "duplicate key value violates unique constraint"})

	mock.ExpectQuery(regexp.QuoteMeta("SELECT schema_definition FROM schema_table WHERE schema_id = $1 AND schema_version = $2")).
		WithArgs("json:jackson:event", "1").
		WillReturnRows(pgxmock.NewRows([]string{"schema_definition"}).AddRow("existing-def"))

	repo := NewRepository(mock, tableName)
	err = repo.Save(context.Background(), testID(), "1", "def")

	var conc schemastore.SchemaConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected SchemaConcurrencyError, got %v", err)
	}
	if conc.RegisteredSchemaDefinition != "existing-def" {
		t.Fatalf("RegisteredSchemaDefinition = %q, want %q", conc.RegisteredSchemaDefinition, "existing-def")
	}
}

func TestListVersions(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT schema_version, schema_definition FROM schema_table WHERE schema_id = $1")).
		WithArgs("json:jackson:event").
		WillReturnRows(pgxmock.NewRows([]string{"schema_version", "schema_definition"}).
			AddRow("1", "def1").
			AddRow("2", "def2"))

	repo := NewRepository(mock, tableName)
	got, err := repo.ListVersions(context.Background(), testID())
	if err != nil {
		t.Fatalf("ListVersions() error = %v", err)
	}
	if len(got) != 2 || got["1"] != "def1" || got["2"] != "def2" {
		t.Fatalf("ListVersions() = %v", got)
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
			AddRow(tableName, "schema_id", "NO", "text").
			AddRow(tableName, "schema_version", "NO", "text").
			AddRow(tableName, "schema_definition", "NO", "text"))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT tco.table_name, kcu.column_name, tco.constraint_name, tco.constraint_type FROM information_schema.table_constraints tco JOIN information_schema.key_column_usage kcu ON kcu.constraint_name = tco.constraint_name AND kcu.constraint_schema = tco.constraint_schema WHERE tco.table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name", "column_name", "constraint_name", "constraint_type"}).
			AddRow(tableName, "schema_id", "schema_table_pkey", "PRIMARY KEY").
			AddRow(tableName, "schema_version", "schema_table_pkey", "PRIMARY KEY"))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT schema_id, schema_version, schema_definition FROM schema_table WHERE schema_id = $1 AND schema_version = $2")).
		WithArgs("<<validating_schema>>", "<<schema_version>>").
		WillReturnRows(pgxmock.NewRows([]string{"schema_id", "schema_version", "schema_definition"}))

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
	if err == nil || err.Error() != "table schema_table does not exist" {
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
			AddRow(tableName, "schema_id", "NO", "int").
			AddRow(tableName, "schema_version", "NO", "text").
			AddRow(tableName, "schema_definition", "NO", "text"))

	repo := NewRepository(mock, tableName)
	err = repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "column schema_table.schema_id type must be text, but it is int instead" {
		t.Fatalf("ValidateSchema() error = %v, want column type mismatch", err)
	}
}

func TestValidateSchemaMissingPrimaryKey(t *testing.T) {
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
			AddRow(tableName, "schema_id", "NO", "text").
			AddRow(tableName, "schema_version", "NO", "text").
			AddRow(tableName, "schema_definition", "NO", "text"))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT tco.table_name, kcu.column_name, tco.constraint_name, tco.constraint_type FROM information_schema.table_constraints tco JOIN information_schema.key_column_usage kcu ON kcu.constraint_name = tco.constraint_name AND kcu.constraint_schema = tco.constraint_schema WHERE tco.table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name", "column_name", "constraint_name", "constraint_type"}).
			AddRow(tableName, "schema_id", "schema_table_pkey", "PRIMARY KEY"))

	repo := NewRepository(mock, tableName)
	err = repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "primary key not found for columns schema_id and schema_version from schema_table" {
		t.Fatalf("ValidateSchema() error = %v, want missing primary key", err)
	}
}
