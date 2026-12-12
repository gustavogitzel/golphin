package postgresql

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/gustavogitzel/golphin/serialization/schemastore"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pashagolub/pgxmock/v4"
)

func TestGetQueryError(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT schema_definition FROM schema_table WHERE schema_id = $1 AND schema_version = $2")).
		WithArgs("json:jackson:event", "1").
		WillReturnError(errors.New("get failed"))

	repo := NewRepository(mock, tableName)
	_, err := repo.Get(context.Background(), testID(), "1")
	if err == nil || err.Error() != "get failed" {
		t.Fatalf("Get() error = %v, want get failed", err)
	}
}

func TestSaveUniqueViolationNotFound(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO schema_table(schema_id, schema_version, schema_definition) VALUES($1, $2, $3)")).
		WithArgs("json:jackson:event", "1", "def").
		WillReturnError(&pgconn.PgError{Code: "23505", Message: "duplicate key"})

	// The follow-up get finds nothing, so the original violation is returned.
	mock.ExpectQuery(regexp.QuoteMeta("SELECT schema_definition FROM schema_table WHERE schema_id = $1 AND schema_version = $2")).
		WithArgs("json:jackson:event", "1").
		WillReturnRows(pgxmock.NewRows([]string{"schema_definition"}))

	repo := NewRepository(mock, tableName)
	err := repo.Save(context.Background(), testID(), "1", "def")

	var conc schemastore.SchemaConcurrencyError
	if errors.As(err, &conc) {
		t.Fatalf("expected original violation, got SchemaConcurrencyError: %v", err)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Fatalf("Save() error = %v, want unique violation", err)
	}
}

func TestSaveUniqueViolationGetError(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO schema_table(schema_id, schema_version, schema_definition) VALUES($1, $2, $3)")).
		WithArgs("json:jackson:event", "1", "def").
		WillReturnError(&pgconn.PgError{Code: "23505", Message: "duplicate key"})

	mock.ExpectQuery(regexp.QuoteMeta("SELECT schema_definition FROM schema_table WHERE schema_id = $1 AND schema_version = $2")).
		WithArgs("json:jackson:event", "1").
		WillReturnError(errors.New("get failed"))

	repo := NewRepository(mock, tableName)
	err := repo.Save(context.Background(), testID(), "1", "def")
	if err == nil || err.Error() != "get failed" {
		t.Fatalf("Save() error = %v, want get failed", err)
	}
}

func TestListVersionsQueryError(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT schema_version, schema_definition FROM schema_table WHERE schema_id = $1")).
		WithArgs("json:jackson:event").
		WillReturnError(errors.New("query failed"))

	repo := NewRepository(mock, tableName)
	_, err := repo.ListVersions(context.Background(), testID())
	if err == nil || err.Error() != "query failed" {
		t.Fatalf("ListVersions() error = %v, want query failed", err)
	}
}

func TestValidateSchemaColumnMissing(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name FROM information_schema.tables WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name"}).AddRow(tableName))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name, column_name, is_nullable, udt_name FROM information_schema.columns WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name", "column_name", "is_nullable", "udt_name"}).
			AddRow(tableName, "schema_id", "NO", "text").
			AddRow(tableName, "schema_version", "NO", "text"))

	repo := NewRepository(mock, tableName)
	err := repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "column schema_table.schema_definition does not exist" {
		t.Fatalf("ValidateSchema() error = %v, want missing column", err)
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
			AddRow(tableName, "schema_id", "YES", "text").
			AddRow(tableName, "schema_version", "NO", "text").
			AddRow(tableName, "schema_definition", "NO", "text"))

	repo := NewRepository(mock, tableName)
	err := repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "column schema_table.schema_id must be not null" {
		t.Fatalf("ValidateSchema() error = %v, want nullable column", err)
	}
}

func TestValidateSchemaRetrieveColumnsError(t *testing.T) {
	mock, _ := pgxmock.NewPool()
	defer mock.Close()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name FROM information_schema.tables WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnRows(pgxmock.NewRows([]string{"table_name"}).AddRow(tableName))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT table_name, column_name, is_nullable, udt_name FROM information_schema.columns WHERE table_name = $1")).
		WithArgs(tableName).
		WillReturnError(errors.New("columns failed"))

	repo := NewRepository(mock, tableName)
	err := repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "columns failed" {
		t.Fatalf("ValidateSchema() error = %v, want columns failed", err)
	}
}

func TestValidateSchemaRetrieveConstraintsError(t *testing.T) {
	mock, _ := pgxmock.NewPool()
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
		WillReturnError(errors.New("constraints failed"))

	repo := NewRepository(mock, tableName)
	err := repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "constraints failed" {
		t.Fatalf("ValidateSchema() error = %v, want constraints failed", err)
	}
}

func TestValidateSchemaQueryError(t *testing.T) {
	mock, _ := pgxmock.NewPool()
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
		WillReturnError(errors.New("query failed"))

	repo := NewRepository(mock, tableName)
	err := repo.ValidateSchema(context.Background())
	if err == nil || err.Error() != "query failed" {
		t.Fatalf("ValidateSchema() error = %v, want query failed", err)
	}
}
