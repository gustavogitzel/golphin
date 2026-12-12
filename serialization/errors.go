package serialization

import "fmt"

// InvalidSchemaKeyError represents a malformed SchemaKey string.
type InvalidSchemaKeyError struct {
	Key string
}

func (e InvalidSchemaKeyError) Error() string {
	return fmt.Sprintf("invalid schema key: %q", e.Key)
}

// SerializerError represents a serialization failure.
type SerializerError struct {
	ID    string
	Cause error
}

func (e SerializerError) Error() string {
	return fmt.Sprintf("failed to serialize %s", e.ID)
}

func (e SerializerError) Unwrap() error { return e.Cause }

// DeserializerError represents a deserialization failure.
type DeserializerError struct {
	ID     string
	Schema string
	Cause  error
}

func (e DeserializerError) Error() string {
	return fmt.Sprintf("failed to deserialize %s using schema %s", e.ID, e.Schema)
}

func (e DeserializerError) Unwrap() error { return e.Cause }

// SerializationProviderNotFoundError occurs when no provider is registered for
// a given encoding+provider.
type SerializationProviderNotFoundError struct {
	Encoding Encoding
	Provider Provider
}

func (e SerializationProviderNotFoundError) Error() string {
	return fmt.Sprintf("no serialization provider found for %q encoding and %q provider", e.Encoding, e.Provider)
}

// DeserializerMismatchError occurs when a provider cannot deserialize data
// with a different encoding/provider.
type DeserializerMismatchError struct {
	ExpectedEncoding Encoding
	ExpectedProvider Provider
	ActualEncoding   Encoding
	ActualProvider   Provider
}

func (e DeserializerMismatchError) Error() string {
	return fmt.Sprintf("deserializer for %q encoding and %q provider cannot deserialize data with %q encoding and %q provider",
		e.ExpectedEncoding, e.ExpectedProvider, e.ActualEncoding, e.ActualProvider)
}

// UnknownSchemaTypeError occurs when a schema type is not recognized.
type UnknownSchemaTypeError struct {
	SchemaType SchemaType
}

func (e UnknownSchemaTypeError) Error() string {
	return fmt.Sprintf("unknown schema type: %s", e.SchemaType)
}
