package serialization

import (
	"bytes"
	"slices"
)

// SerializedData holds serialized bytes plus the metadata needed to
// deserialize them (encoding, provider, schema, transfer encoding).
// It is immutable: transforming methods return a copy. Because it carries a
// []byte it is not natively comparable with ==; use Equal.
type SerializedData struct {
	Data                    []byte
	Encoding                Encoding
	Provider                Provider
	SchemaType              SchemaType
	SchemaVersion           SchemaVersion
	SchemaDefinition        SchemaDefinition
	SchemaCompatibilityMode SchemaCompatibilityMode
	TransferEncoding        []string
}

// SchemaKey derives the SchemaKey of this data.
func (d SerializedData) SchemaKey() SchemaKey {
	return SchemaKey{
		Encoding:      d.Encoding,
		Provider:      d.Provider,
		SchemaType:    d.SchemaType,
		SchemaVersion: d.SchemaVersion,
	}
}

// AddTransferEncoding returns a copy with Data transformed by encode and name
// appended to TransferEncoding. It is idempotent: if name is already present,
// the receiver is returned unchanged.
func (d SerializedData) AddTransferEncoding(name string, encode func([]byte) ([]byte, error)) (SerializedData, error) {
	if slices.Contains(d.TransferEncoding, name) {
		return d, nil
	}
	encoded, err := encode(d.Data)
	if err != nil {
		return d, err
	}
	out := d.clone()
	out.Data = encoded
	out.TransferEncoding = append(out.TransferEncoding, name)
	return out, nil
}

// RemoveTransferEncoding returns a copy with Data transformed back by decode
// and name removed from TransferEncoding. It is idempotent: if name is absent,
// the receiver is returned unchanged.
func (d SerializedData) RemoveTransferEncoding(name string, decode func([]byte) ([]byte, error)) (SerializedData, error) {
	if !slices.Contains(d.TransferEncoding, name) {
		return d, nil
	}
	decoded, err := decode(d.Data)
	if err != nil {
		return d, err
	}
	out := d.clone()
	out.Data = decoded
	out.TransferEncoding = slices.DeleteFunc(out.TransferEncoding, func(e string) bool { return e == name })
	return out, nil
}

// Equal reports whether d and other hold the same value (bytes and metadata).
// Nil and empty slices compare equal.
func (d SerializedData) Equal(other SerializedData) bool {
	return bytes.Equal(d.Data, other.Data) &&
		d.Encoding == other.Encoding &&
		d.Provider == other.Provider &&
		d.SchemaType == other.SchemaType &&
		d.SchemaVersion == other.SchemaVersion &&
		d.SchemaDefinition == other.SchemaDefinition &&
		d.SchemaCompatibilityMode == other.SchemaCompatibilityMode &&
		slices.Equal(d.TransferEncoding, other.TransferEncoding)
}

// clone returns a shallow copy with TransferEncoding deep-copied.
func (d SerializedData) clone() SerializedData {
	d.TransferEncoding = slices.Clone(d.TransferEncoding)
	return d
}
