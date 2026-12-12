package avro

import (
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
)

func TestAvroErrorMessages(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"schema version not found", SchemaVersionNotFoundError{Version: "99"}, `schema version "99" not found, data cannot be deserialized`},
		{"compatibility", CompatibilityError{Version: "1"}, `schema is not compatible with version "1": `},
		{"missing schema", MissingSchemaError{Encoding: serialization.BINARY}, `binary data cannot be deserialized without a schema type or schema definition`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.want {
				t.Fatalf("Error() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestCanReadMismatchedTypes(t *testing.T) {
	record := parse(t, `{"type":"record","name":"T","fields":[{"name":"a","type":"string"}]}`)
	primitive := parse(t, `"string"`)

	if canRead(record, primitive) {
		t.Fatal("record reader must not read primitive writer")
	}
	if canRead(primitive, record) {
		t.Fatal("primitive reader must not read record writer")
	}
}

func TestSchemaTypeOfFallback(t *testing.T) {
	// array schema is not a NamedSchema, so schemaTypeOf falls back to its Type.
	schema := parse(t, `{"type":"array","items":"string"}`)
	if got := schemaTypeOf(schema); got != "array" {
		t.Fatalf("schemaTypeOf = %q, want array", got)
	}
}
