package avro

import (
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/hamba/avro/v2"
)

// SchemaVersionRegistry registers multiple schema versions plus the current
// version and its compatibility mode.
type SchemaVersionRegistry struct {
	versions          map[serialization.SchemaVersion]avro.Schema
	currentVersion    serialization.SchemaVersion
	compatibilityMode serialization.SchemaCompatibilityMode
}

// NewSchemaVersionRegistry builds a registry from versioned schema definitions.
// The current version must be present in versions.
func NewSchemaVersionRegistry(
	currentVersion serialization.SchemaVersion,
	compatibilityMode serialization.SchemaCompatibilityMode,
	versions map[serialization.SchemaVersion]string,
) (*SchemaVersionRegistry, error) {
	parsed := make(map[serialization.SchemaVersion]avro.Schema, len(versions))
	for version, def := range versions {
		schema, err := avro.Parse(def)
		if err != nil {
			return nil, err
		}
		parsed[version] = schema
	}
	if _, ok := parsed[currentVersion]; !ok {
		return nil, SchemaVersionNotFoundError{Version: currentVersion}
	}
	return &SchemaVersionRegistry{
		versions:          parsed,
		currentVersion:    currentVersion,
		compatibilityMode: compatibilityMode,
	}, nil
}

// SchemaOf returns the parsed schema for a version.
func (r *SchemaVersionRegistry) SchemaOf(version serialization.SchemaVersion) (avro.Schema, error) {
	schema, ok := r.versions[version]
	if !ok {
		return nil, SchemaVersionNotFoundError{Version: version}
	}
	return schema, nil
}

// CurrentVersion returns the current schema version.
func (r *SchemaVersionRegistry) CurrentVersion() serialization.SchemaVersion { return r.currentVersion }

// CurrentSchema returns the parsed schema of the current version.
func (r *SchemaVersionRegistry) CurrentSchema() (avro.Schema, error) {
	return r.SchemaOf(r.currentVersion)
}

// CompatibilityMode returns the compatibility mode of the registry.
func (r *SchemaVersionRegistry) CompatibilityMode() serialization.SchemaCompatibilityMode {
	return r.compatibilityMode
}

// schemaTypeOf derives the SchemaType of a schema (the record/array name, or the
// primitive type).
func schemaTypeOf(schema avro.Schema) serialization.SchemaType {
	if named, ok := schema.(interface{ FullName() string }); ok {
		return serialization.SchemaType(named.FullName())
	}
	return serialization.SchemaType(string(schema.Type()))
}
