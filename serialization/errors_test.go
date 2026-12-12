package serialization

import (
	"errors"
	"testing"
)

func TestSerializerErrorUnwrap(t *testing.T) {
	cause := errors.New("boom")
	err := SerializerError{ID: "x", Cause: cause}
	if !errors.Is(err, cause) {
		t.Fatal("SerializerError must unwrap to cause")
	}
}

func TestDeserializerErrorUnwrap(t *testing.T) {
	cause := errors.New("boom")
	err := DeserializerError{ID: "x", Schema: "s", Cause: cause}
	if !errors.Is(err, cause) {
		t.Fatal("DeserializerError must unwrap to cause")
	}
}

func TestSerializationErrorMessages(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"serializer", SerializerError{ID: "x", Cause: errors.New("c")}, "failed to serialize x"},
		{"deserializer", DeserializerError{ID: "x", Schema: "s", Cause: errors.New("c")}, "failed to deserialize x using schema s"},
		{"provider not found", SerializationProviderNotFoundError{Encoding: JSON, Provider: JACKSON}, `no serialization provider found for "json" encoding and "jackson" provider`},
		{"mismatch", DeserializerMismatchError{ExpectedEncoding: JSON, ExpectedProvider: JACKSON, ActualEncoding: BINARY, ActualProvider: AVRO}, `deserializer for "json" encoding and "jackson" provider cannot deserialize data with "binary" encoding and "avro" provider`},
		{"invalid schema key", InvalidSchemaKeyError{Key: "bad"}, `invalid schema key: "bad"`},
		{"unknown schema type", UnknownSchemaTypeError{SchemaType: "x"}, "unknown schema type: x"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.want {
				t.Fatalf("Error() = %q, want %q", got, tt.want)
			}
		})
	}
}
