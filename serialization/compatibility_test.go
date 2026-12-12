package serialization

import (
	"errors"
	"testing"
)

type stubCompatibilityProvider struct {
	encoding Encoding
	provider Provider
	err      error
	called   bool
}

func (p *stubCompatibilityProvider) Encoding() Encoding { return p.encoding }
func (p *stubCompatibilityProvider) Provider() Provider { return p.provider }
func (p *stubCompatibilityProvider) CheckCompatibility(SchemaDefinition, map[SchemaVersion]SchemaDefinition, SchemaCompatibilityMode) error {
	p.called = true
	return p.err
}

func TestSchemaCompatibilityCheckerSupports(t *testing.T) {
	checker := NewSchemaCompatibilityChecker([]SchemaCompatibilityProvider{
		&stubCompatibilityProvider{encoding: JSON, provider: JACKSON},
	})

	if !checker.Supports(JSON, JACKSON) {
		t.Fatal("Supports(JSON, JACKSON) must be true")
	}
	if checker.Supports(BINARY, AVRO) {
		t.Fatal("Supports(BINARY, AVRO) must be false")
	}
}

func TestSchemaCompatibilityCheckerCheck(t *testing.T) {
	provider := &stubCompatibilityProvider{encoding: JSON, provider: JACKSON}
	checker := NewSchemaCompatibilityChecker([]SchemaCompatibilityProvider{provider})

	key := SchemaKey{Encoding: JSON, Provider: JACKSON, SchemaType: "order", SchemaVersion: "1"}
	if err := checker.CheckCompatibility(key, "schema", nil, BackwardTransitive); err != nil {
		t.Fatalf("CheckCompatibility: %v", err)
	}
	if !provider.called {
		t.Fatal("provider must be called")
	}
}

func TestSchemaCompatibilityCheckerNotFound(t *testing.T) {
	checker := NewSchemaCompatibilityChecker([]SchemaCompatibilityProvider{
		&stubCompatibilityProvider{encoding: JSON, provider: JACKSON},
	})

	key := SchemaKey{Encoding: BINARY, Provider: AVRO, SchemaVersion: "1"}
	err := checker.CheckCompatibility(key, "schema", nil, BackwardTransitive)
	var notFound SerializationProviderNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected SerializationProviderNotFoundError, got %v", err)
	}
}
