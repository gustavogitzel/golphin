package schemaregistry

import (
	"encoding/binary"
)

// Wire format constants.
const (
	// magicByte is the leading byte of a schema-registry prefixed payload.
	magicByte = 0x0
	// schemaIDSize is the number of bytes of the big-endian schema id.
	schemaIDSize = 4
	// payloadHeaderSize is the total prefix size: magic byte + schema id.
	payloadHeaderSize = 1 + schemaIDSize
)

// writeSchemaID prepends the schema registry wire header (magic byte + 4-byte
// big-endian id) to the payload.
func writeSchemaID(schemaID int, payload []byte) []byte {
	out := make([]byte, 0, payloadHeaderSize+len(payload))
	out = append(out, magicByte)
	out = binary.BigEndian.AppendUint32(out, uint32(schemaID))
	out = append(out, payload...)
	return out
}

// readSchemaID extracts the schema id and remaining payload from a wire-form
// payload. The caller must guarantee len(payload) >= payloadHeaderSize and
// payload[0] == magicByte.
func readSchemaID(payload []byte) (schemaID int, data []byte) {
	return int(binary.BigEndian.Uint32(payload[1:payloadHeaderSize])), payload[payloadHeaderSize:]
}
