package serialization

// SchemaCompatibilityChecker checks schema evolution compatibility.
type SchemaCompatibilityChecker interface {
	Supports(encoding Encoding, provider Provider) bool
	CheckCompatibility(key SchemaKey, definition SchemaDefinition, versions map[SchemaVersion]SchemaDefinition, mode SchemaCompatibilityMode) error
}

// SchemaCompatibilityProvider checks compatibility for a specific
// encoding+provider.
type SchemaCompatibilityProvider interface {
	SerializationProvider
	CheckCompatibility(definition SchemaDefinition, versions map[SchemaVersion]SchemaDefinition, mode SchemaCompatibilityMode) error
}

type schemaCompatibilityChecker struct {
	providers map[providerKey]SchemaCompatibilityProvider
}

// NewSchemaCompatibilityChecker builds a checker from the given providers.
func NewSchemaCompatibilityChecker(providers []SchemaCompatibilityProvider) SchemaCompatibilityChecker {
	m := make(map[providerKey]SchemaCompatibilityProvider, len(providers))
	for _, p := range providers {
		m[providerKey{encoding: p.Encoding(), provider: p.Provider()}] = p
	}
	return &schemaCompatibilityChecker{providers: m}
}

func (c *schemaCompatibilityChecker) Supports(encoding Encoding, provider Provider) bool {
	_, ok := c.providers[providerKey{encoding: encoding, provider: provider}]
	return ok
}

func (c *schemaCompatibilityChecker) CheckCompatibility(key SchemaKey, definition SchemaDefinition, versions map[SchemaVersion]SchemaDefinition, mode SchemaCompatibilityMode) error {
	p, ok := c.providers[providerKey{encoding: key.Encoding, provider: key.Provider}]
	if !ok {
		return SerializationProviderNotFoundError{Encoding: key.Encoding, Provider: key.Provider}
	}
	return p.CheckCompatibility(definition, versions, mode)
}
