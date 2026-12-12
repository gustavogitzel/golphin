// Package scylla provides a ScyllaDB/Cassandra-backed SchemaRepository.
// The target table uses a composite primary key (id text, version text) with
// version as the clustering key. Each schema version is persisted as one row.
package scylla

import (
	"context"
	"errors"

	"github.com/gocql/gocql"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
)

// Repository is a ScyllaDB-backed SchemaRepository.
// The target table must have the columns id (text), version (text) and
// definition (text) with a primary key on (id, version).
type Repository struct {
	db        Session
	tableName string
}

// NewRepository builds a ScyllaDB schema repository for the given table. The
// table name is a trusted identifier set at configuration time.
func NewRepository(session *gocql.Session, tableName string) *Repository {
	return &Repository{db: NewSession(session), tableName: tableName}
}

// ValidateSchema is a no-op: ScyllaDB tables are provisioned out-of-band (e.g.
// by a migration job), so there is no migration to run at startup.
func (r *Repository) ValidateSchema(context.Context) error {
	return nil
}

// ListVersions returns all registered versions of a schema id.
func (r *Repository) ListVersions(ctx context.Context, id schemastore.SchemaID) (map[serialization.SchemaVersion]serialization.SchemaDefinition, error) {
	iter := r.db.Query("SELECT version, definition FROM "+r.tableName+" WHERE id = ?", id.String()).WithContext(ctx).Iter()
	defer iter.Close()

	var version, definition string
	out := make(map[serialization.SchemaVersion]serialization.SchemaDefinition)
	for iter.Scan(&version, &definition) {
		out[serialization.SchemaVersion(version)] = serialization.SchemaDefinition(definition)
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	return out, nil
}

// Save registers a schema definition under id+version. A concurrent write of
// the same id+version surfaces as a SchemaConcurrencyError carrying the
// already-registered definition.
func (r *Repository) Save(ctx context.Context, id schemastore.SchemaID, version serialization.SchemaVersion, definition serialization.SchemaDefinition) error {
	applied, err := r.db.Query(
		"INSERT INTO "+r.tableName+" (id, version, definition) VALUES (?, ?, ?) IF NOT EXISTS",
		id.String(), string(version), string(definition),
	).WithContext(ctx).MapScanCAS(map[string]interface{}{})
	if err != nil {
		return err
	}
	if !applied {
		registered, getErr := r.Get(ctx, id, version)
		if getErr != nil {
			return getErr
		}
		return schemastore.SchemaConcurrencyError{
			ID:                         id,
			Version:                    version,
			RegisteredSchemaDefinition: registered,
		}
	}
	return nil
}

// Get returns the schema definition for id+version. A missing schema is
// represented by an empty definition and a nil error.
func (r *Repository) Get(ctx context.Context, id schemastore.SchemaID, version serialization.SchemaVersion) (serialization.SchemaDefinition, error) {
	var definition string
	err := r.db.Query(
		"SELECT definition FROM "+r.tableName+" WHERE id = ? AND version = ?",
		id.String(), string(version),
	).WithContext(ctx).Scan(&definition)
	if errors.Is(err, gocql.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return serialization.SchemaDefinition(definition), nil
}

// Compile-time interface compliance.
var _ schemastore.SchemaRepository = (*Repository)(nil)
