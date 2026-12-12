package avro

import (
	"fmt"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/hamba/avro/v2"
)

// Encoder serializes an Avro value into bytes under a specific data encoding.
// The encoding is an independent axis from the provider (avro): BINARY is
// implemented, JSON is reserved for a future Avro JSON encoding.
type Encoder interface {
	Encoding() serialization.Encoding
	Marshal(schema avro.Schema, v any) ([]byte, error)
}

// Decoder deserializes bytes into an Avro value under a specific data encoding.
type Decoder interface {
	Encoding() serialization.Encoding
	Unmarshal(schema avro.Schema, data []byte, v any) error
}

// BinaryEncoder encodes Avro data using the binary encoding.
type BinaryEncoder struct{}

// Encoding returns BINARY.
func (BinaryEncoder) Encoding() serialization.Encoding { return serialization.BINARY }

// Marshal serializes v to Avro binary.
func (BinaryEncoder) Marshal(schema avro.Schema, v any) ([]byte, error) {
	return avro.Marshal(schema, v)
}

// Unmarshal deserializes Avro binary data into v.
func (BinaryEncoder) Unmarshal(schema avro.Schema, data []byte, v any) error {
	return avro.Unmarshal(schema, data, v)
}

// NewEncoder returns the Avro encoder for the given serialization encoding.
// BINARY is supported; JSON is not yet implemented (future Avro JSON encoding).
func NewEncoder(encoding serialization.Encoding) (Encoder, error) {
	switch encoding {
	case serialization.BINARY:
		return BinaryEncoder{}, nil
	default:
		return nil, fmt.Errorf("avro encoding %q is not supported yet", encoding)
	}
}

// NewDecoder returns the Avro decoder for the given serialization encoding.
// BINARY is supported; JSON is not yet implemented (future Avro JSON encoding).
func NewDecoder(encoding serialization.Encoding) (Decoder, error) {
	switch encoding {
	case serialization.BINARY:
		return BinaryEncoder{}, nil
	default:
		return nil, fmt.Errorf("avro encoding %q is not supported yet", encoding)
	}
}

// Compile-time interface compliance.
var (
	_ Encoder = BinaryEncoder{}
	_ Decoder = BinaryEncoder{}
)
