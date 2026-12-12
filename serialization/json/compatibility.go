package json

import "github.com/gustavogitzel/golphin/serialization"

// CompatibilityProvider reports Jackson schema compatibility. JSON carries no
// formal schema evolution rules, so every definition is considered compatible.
type CompatibilityProvider struct {
	encoding serialization.Encoding
}

// NewCompatibilityProvider builds a compatibility provider for the given
// encoding (JSON).
func NewCompatibilityProvider(encoding serialization.Encoding) *CompatibilityProvider {
	return &CompatibilityProvider{encoding: encoding}
}

// Encoding returns the provider's encoding.
func (p *CompatibilityProvider) Encoding() serialization.Encoding { return p.encoding }

// Provider returns JACKSON.
func (p *CompatibilityProvider) Provider() serialization.Provider { return serialization.JACKSON }

// CheckCompatibility always succeeds: Jackson has no schema compatibility
// contract.
func (p *CompatibilityProvider) CheckCompatibility(
	_ serialization.SchemaDefinition,
	_ map[serialization.SchemaVersion]serialization.SchemaDefinition,
	_ serialization.SchemaCompatibilityMode,
) error {
	return nil
}
