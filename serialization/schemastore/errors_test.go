package schemastore

import (
	"strings"
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
)

func TestErrorMessages(t *testing.T) {
	id := SchemaID{Encoding: serialization.JSON, Provider: serialization.JACKSON, SchemaType: "event"}

	tests := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "not found",
			err:  SchemaNotFoundError{ID: id, Version: "1"},
			want: "not found",
		},
		{
			name: "conflict",
			err:  SchemaConflictError{ID: id, Version: "1"},
			want: "immutable",
		},
		{
			name: "concurrency",
			err:  SchemaConcurrencyError{ID: id, Version: "1"},
			want: "concurrent",
		},
		{
			name: "invalid id",
			err:  InvalidSchemaIDError{ID: "x:y"},
			want: "invalid schema id",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if msg := tt.err.Error(); !strings.Contains(msg, tt.want) {
				t.Fatalf("Error() = %q, want substring %q", msg, tt.want)
			}
		})
	}
}
