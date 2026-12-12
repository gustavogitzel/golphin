// Package postgresql provides a PostgreSQL-backed SchemaRepository.
package postgresql

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// uniqueViolationCode is the PostgreSQL SQLSTATE for a unique constraint
// violation (duplicate key).
const uniqueViolationCode = "23505"

// Querier is the subset of pgx operations the repository needs. It is satisfied
// by *pgxpool.Pool and pgx.Tx.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Repository is a PostgreSQL-backed SchemaRepository.
// The target table must have the columns schema_id, schema_version and
// schema_definition (all text, not null) with a primary key on (schema_id,
// schema_version). ValidateSchema enforces this contract.
type Repository struct {
	db        Querier
	tableName string
}

// NewRepository builds a PostgreSQL schema repository for the given table. The
// table name is a trusted identifier set at configuration time.
func NewRepository(db Querier, tableName string) *Repository {
	return &Repository{db: db, tableName: tableName}
}

// ValidateSchema checks that the table exists, has the expected columns and a
// primary key on (schema_id, schema_version), and that the query is runnable.
func (r *Repository) ValidateSchema(ctx context.Context) error {
	if err := r.validateTable(ctx); err != nil {
		return err
	}
	return r.validateQuery(ctx)
}

// ListVersions returns all registered versions of a schema id.
func (r *Repository) ListVersions(ctx context.Context, id schemastore.SchemaID) (map[serialization.SchemaVersion]serialization.SchemaDefinition, error) {
	rows, err := r.db.Query(ctx,
		"SELECT schema_version, schema_definition FROM "+r.tableName+" WHERE schema_id = $1",
		id.String(),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[serialization.SchemaVersion]serialization.SchemaDefinition)
	for rows.Next() {
		var version, definition string
		if err := rows.Scan(&version, &definition); err != nil {
			return nil, err
		}
		out[serialization.SchemaVersion(version)] = serialization.SchemaDefinition(definition)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// Save registers a schema definition under id+version. A concurrent write of
// the same id+version surfaces as a SchemaConcurrencyError carrying the
// already-registered definition.
func (r *Repository) Save(ctx context.Context, id schemastore.SchemaID, version serialization.SchemaVersion, definition serialization.SchemaDefinition) error {
	_, err := r.db.Exec(ctx,
		"INSERT INTO "+r.tableName+"(schema_id, schema_version, schema_definition) VALUES($1, $2, $3)",
		id.String(), string(version), string(definition),
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == uniqueViolationCode {
			registered, getErr := r.Get(ctx, id, version)
			if getErr != nil {
				return getErr
			}
			if registered != "" {
				return schemastore.SchemaConcurrencyError{
					ID:                         id,
					Version:                    version,
					RegisteredSchemaDefinition: registered,
				}
			}
		}
		return err
	}
	return nil
}

// Get returns the schema definition for id+version. A missing schema is
// represented by an empty definition and a nil error.
func (r *Repository) Get(ctx context.Context, id schemastore.SchemaID, version serialization.SchemaVersion) (serialization.SchemaDefinition, error) {
	var definition string
	err := r.db.QueryRow(ctx,
		"SELECT schema_definition FROM "+r.tableName+" WHERE schema_id = $1 AND schema_version = $2",
		id.String(), string(version),
	).Scan(&definition)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return serialization.SchemaDefinition(definition), nil
}

// --- schema validation ---

type pgColumn struct {
	tableName  string
	columnName string
	isNullable bool
	udtName    string
}

type pgConstraint struct {
	tableName      string
	columnName     string
	constraintName string
	constraintType string
}

func (r *Repository) validateTable(ctx context.Context) error {
	if err := r.validateTableExists(ctx); err != nil {
		return err
	}

	columns, err := r.retrieveColumns(ctx)
	if err != nil {
		return err
	}
	for _, column := range []string{"schema_id", "schema_version", "schema_definition"} {
		c, err := findColumn(columns, r.tableName, column)
		if err != nil {
			return err
		}
		if c.udtName != "text" {
			return fmt.Errorf("column %s.%s type must be text, but it is %s instead", r.tableName, column, c.udtName)
		}
		if c.isNullable {
			return fmt.Errorf("column %s.%s must be not null", r.tableName, column)
		}
	}

	constraints, err := r.retrieveConstraints(ctx)
	if err != nil {
		return err
	}
	primaryKeys := map[string]bool{}
	for _, c := range constraints {
		if strings.EqualFold(c.constraintType, "primary key") {
			primaryKeys[c.columnName] = true
		}
	}
	if len(primaryKeys) != 2 || !primaryKeys["schema_id"] || !primaryKeys["schema_version"] {
		return fmt.Errorf("primary key not found for columns schema_id and schema_version from %s", r.tableName)
	}
	return nil
}

func (r *Repository) validateTableExists(ctx context.Context) error {
	var table string
	err := r.db.QueryRow(ctx,
		"SELECT table_name FROM information_schema.tables WHERE table_name = $1",
		r.tableName,
	).Scan(&table)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("table %s does not exist", r.tableName)
	}
	return err
}

func (r *Repository) retrieveColumns(ctx context.Context) ([]pgColumn, error) {
	rows, err := r.db.Query(ctx,
		"SELECT table_name, column_name, is_nullable, udt_name FROM information_schema.columns WHERE table_name = $1",
		r.tableName,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var columns []pgColumn
	for rows.Next() {
		var c pgColumn
		var nullable string
		if err := rows.Scan(&c.tableName, &c.columnName, &nullable, &c.udtName); err != nil {
			return nil, err
		}
		c.isNullable = nullable == "YES"
		columns = append(columns, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return columns, nil
}

func (r *Repository) retrieveConstraints(ctx context.Context) ([]pgConstraint, error) {
	rows, err := r.db.Query(ctx,
		"SELECT tco.table_name, kcu.column_name, tco.constraint_name, tco.constraint_type "+
			"FROM information_schema.table_constraints tco "+
			"JOIN information_schema.key_column_usage kcu "+
			"ON kcu.constraint_name = tco.constraint_name AND kcu.constraint_schema = tco.constraint_schema "+
			"WHERE tco.table_name = $1",
		r.tableName,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var constraints []pgConstraint
	for rows.Next() {
		var c pgConstraint
		if err := rows.Scan(&c.tableName, &c.columnName, &c.constraintName, &c.constraintType); err != nil {
			return nil, err
		}
		constraints = append(constraints, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return constraints, nil
}

func (r *Repository) validateQuery(ctx context.Context) error {
	rows, err := r.db.Query(ctx,
		"SELECT schema_id, schema_version, schema_definition FROM "+r.tableName+" WHERE schema_id = $1 AND schema_version = $2",
		"<<validating_schema>>", "<<schema_version>>",
	)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		// drain the (empty) result set
	}
	return rows.Err()
}

func findColumn(columns []pgColumn, tableName, name string) (pgColumn, error) {
	for _, c := range columns {
		if c.columnName == name {
			return c, nil
		}
	}
	return pgColumn{}, fmt.Errorf("column %s.%s does not exist", tableName, name)
}
