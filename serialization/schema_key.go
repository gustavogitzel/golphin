package serialization

import (
	"strings"
	"unicode"
)

// SchemaKey uniquely identifies a schema: encoding, provider, schema type and
// version.
type SchemaKey struct {
	Encoding      Encoding
	Provider      Provider
	SchemaType    SchemaType
	SchemaVersion SchemaVersion
}

const schemaKeySeparator = ":"

// String returns the canonical "encoding:provider:schemaType:version" form,
// omitting schemaType when empty.
func (k SchemaKey) String() string {
	var b strings.Builder
	b.WriteString(string(k.Encoding))
	b.WriteString(schemaKeySeparator)
	b.WriteString(string(k.Provider))
	if k.SchemaType != "" {
		b.WriteString(schemaKeySeparator)
		b.WriteString(string(k.SchemaType))
	}
	b.WriteString(schemaKeySeparator)
	b.WriteString(string(k.SchemaVersion))
	return b.String()
}

// ParseSchemaKey rebuilds a SchemaKey from its string form (3 or 4 parts).
func ParseSchemaKey(s string) (SchemaKey, error) {
	if s == "" || strings.IndexFunc(s, unicode.IsSpace) >= 0 {
		return SchemaKey{}, InvalidSchemaKeyError{Key: s}
	}
	parts := strings.Split(s, schemaKeySeparator)
	for _, p := range parts {
		if p == "" {
			return SchemaKey{}, InvalidSchemaKeyError{Key: s}
		}
	}
	switch len(parts) {
	case 3:
		return SchemaKey{
			Encoding:      Encoding(parts[0]),
			Provider:      Provider(parts[1]),
			SchemaVersion: SchemaVersion(parts[2]),
		}, nil
	case 4:
		return SchemaKey{
			Encoding:      Encoding(parts[0]),
			Provider:      Provider(parts[1]),
			SchemaType:    SchemaType(parts[2]),
			SchemaVersion: SchemaVersion(parts[3]),
		}, nil
	default:
		return SchemaKey{}, InvalidSchemaKeyError{Key: s}
	}
}
