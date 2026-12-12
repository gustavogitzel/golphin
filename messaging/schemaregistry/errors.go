package schemaregistry

import "fmt"

// SchemaNotFoundError occurs when a schema is not registered for the expected
// subject on the schema registry.
type SchemaNotFoundError struct {
	Subject  string
	SchemaID int
}

func (e SchemaNotFoundError) Error() string {
	return fmt.Sprintf("schema not found for subject %s and id %d on schema registry", e.Subject, e.SchemaID)
}

// UnsupportedSchemaProviderError occurs when a schema type is not supported by
// any schema provider.
type UnsupportedSchemaProviderError struct {
	TypeName string
}

func (e UnsupportedSchemaProviderError) Error() string {
	return fmt.Sprintf("schema provider not supported: %s", e.TypeName)
}

// UnsupportedCompatibilityModeError occurs when a schema compatibility mode is
// not recognized by the Confluent client.
type UnsupportedCompatibilityModeError struct {
	Mode string
}

func (e UnsupportedCompatibilityModeError) Error() string {
	return fmt.Sprintf("unsupported schema compatibility mode: %s", e.Mode)
}

// ConnectionError wraps a failure to reach the schema registry during
// initialization.
type ConnectionError struct {
	Cause error
}

func (e ConnectionError) Error() string {
	return "failed to test schema registry connection. check all the properties before trying again"
}

func (e ConnectionError) Unwrap() error { return e.Cause }
