package schemastore

import "github.com/gustavogitzel/golphin/serialization"

// SchemaID identifies a schema independently of its version: encoding, provider
// and schema type.
type SchemaID struct {
	Encoding   serialization.Encoding
	Provider   serialization.Provider
	SchemaType serialization.SchemaType
}

const schemaIDSeparator = ":"

// String returns the canonical "encoding:provider:schemaType" form.
func (id SchemaID) String() string {
	return string(id.Encoding) + schemaIDSeparator + string(id.Provider) + schemaIDSeparator + string(id.SchemaType)
}

// SchemaIDFromKey derives a SchemaID from a SchemaKey, dropping the version. It
// fails when the key has no schema type.
func SchemaIDFromKey(key serialization.SchemaKey) (SchemaID, error) {
	if key.SchemaType == "" {
		return SchemaID{}, InvalidSchemaIDError{ID: key.String()}
	}
	return SchemaID{
		Encoding:   key.Encoding,
		Provider:   key.Provider,
		SchemaType: key.SchemaType,
	}, nil
}
