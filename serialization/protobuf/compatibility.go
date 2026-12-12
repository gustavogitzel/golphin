package protobuf

import "github.com/gustavogitzel/golphin/serialization"

// CompatibilityProvider reports Protobuf schema compatibility. Protobuf
// evolution rules are enforced by the message schema (field numbers), not by a
// separate compatibility registry, so every definition is considered
// compatible here.
type CompatibilityProvider struct {
	encoding serialization.Encoding
}

// NewCompatibilityProvider builds a compatibility provider for the given
// encoding (BINARY).
func NewCompatibilityProvider(encoding serialization.Encoding) *CompatibilityProvider {
	return &CompatibilityProvider{encoding: encoding}
}

// Encoding returns the provider's encoding.
func (p *CompatibilityProvider) Encoding() serialization.Encoding { return p.encoding }

// Provider returns PROTOBUF.
func (p *CompatibilityProvider) Provider() serialization.Provider { return serialization.PROTOBUF }

// CheckCompatibility always succeeds: protobuf compatibility is structural
// (field numbers/types), enforced at decode time.
func (p *CompatibilityProvider) CheckCompatibility(
	_ serialization.SchemaDefinition,
	_ map[serialization.SchemaVersion]serialization.SchemaDefinition,
	_ serialization.SchemaCompatibilityMode,
) error {
	return nil
}

// Compile-time interface compliance.
var _ serialization.SchemaCompatibilityProvider = (*CompatibilityProvider)(nil)
