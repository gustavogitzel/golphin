package serialization

import (
	"fmt"
	"strings"
)

// Encoding identifies the serialization format.
type Encoding string

const (
	JSON   Encoding = "json"
	BINARY Encoding = "binary"
)

// ParseEncoding parses an encoding name into an Encoding, rejecting unknown
// values (used to validate the config's `serialization.encoding`).
func ParseEncoding(s string) (Encoding, error) {
	switch Encoding(s) {
	case JSON, BINARY:
		return Encoding(s), nil
	default:
		return "", fmt.Errorf("unknown serialization encoding %q", s)
	}
}

// Provider identifies the serialization implementation.
type Provider string

const (
	AVRO     Provider = "avro"
	JACKSON  Provider = "jackson"
	PROTOBUF Provider = "protobuf"
)

// ParseProvider parses a provider name into a Provider, rejecting unknown values
// (used to validate the config's `serialization.provider`).
func ParseProvider(s string) (Provider, error) {
	switch Provider(s) {
	case AVRO, JACKSON, PROTOBUF:
		return Provider(s), nil
	default:
		return "", fmt.Errorf("unknown serialization provider %q", s)
	}
}

// SchemaType identifies a schema type. The zero value ("") means absent.
type SchemaType string

// SchemaVersion identifies a schema version. The zero value ("") means absent.
type SchemaVersion string

// Compare compares two schema versions lexicographically, returning -1, 0 or 1.
func (v SchemaVersion) Compare(other SchemaVersion) int {
	return strings.Compare(string(v), string(other))
}

// SchemaDefinition holds a schema definition. The zero value ("") means absent.
type SchemaDefinition string

// SchemaCompatibilityMode is the compatibility mode for schema evolution.
type SchemaCompatibilityMode string

const (
	BackwardTransitive SchemaCompatibilityMode = "backward_transitive"
	ForwardTransitive  SchemaCompatibilityMode = "forward_transitive"
	FullTransitive     SchemaCompatibilityMode = "full_transitive"
)

// Base64 is the built-in transfer encoding value. Others (e.g. lz4) will be
// added in their own modules.
const Base64 = "base64"
