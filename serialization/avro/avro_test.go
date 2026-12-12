package avro

import (
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
)

const registryOrderSchema = `{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"total","type":"int"}]}`

func TestSchemaVersionRegistry(t *testing.T) {
	registry, err := NewSchemaVersionRegistry(
		"1",
		serialization.BackwardTransitive,
		map[serialization.SchemaVersion]string{"1": registryOrderSchema},
	)
	if err != nil {
		t.Fatalf("NewSchemaVersionRegistry: %v", err)
	}
	if registry.CurrentVersion() != "1" {
		t.Fatalf("CurrentVersion = %v, want 1", registry.CurrentVersion())
	}
	if registry.CompatibilityMode() != serialization.BackwardTransitive {
		t.Fatalf("CompatibilityMode = %v, want BackwardTransitive", registry.CompatibilityMode())
	}
	if _, err := registry.CurrentSchema(); err != nil {
		t.Fatalf("CurrentSchema: %v", err)
	}
}

func TestSchemaVersionRegistryMissingCurrent(t *testing.T) {
	_, err := NewSchemaVersionRegistry(
		"2",
		serialization.BackwardTransitive,
		map[serialization.SchemaVersion]string{"1": registryOrderSchema},
	)
	var notFound SchemaVersionNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected SchemaVersionNotFoundError, got %v", err)
	}
}

func TestCompatibilityBackward(t *testing.T) {
	current := `{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"total","type":"int"},{"name":"note","type":"string","default":""}]}`
	old := `{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"total","type":"int"}]}`

	checker := NewCompatibilityProvider(serialization.BINARY)
	err := checker.CheckCompatibility(
		serialization.SchemaDefinition(current),
		map[serialization.SchemaVersion]serialization.SchemaDefinition{"1": serialization.SchemaDefinition(old)},
		serialization.BackwardTransitive,
	)
	if err != nil {
		t.Fatalf("backward compatible must pass, got %v", err)
	}
}

func TestCompatibilityBackwardFails(t *testing.T) {
	current := `{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"total","type":"int"}]}`
	old := `{"type":"record","name":"Order","fields":[{"name":"id","type":"int"},{"name":"total","type":"int"}]}`

	checker := NewCompatibilityProvider(serialization.BINARY)
	err := checker.CheckCompatibility(
		serialization.SchemaDefinition(current),
		map[serialization.SchemaVersion]serialization.SchemaDefinition{"1": serialization.SchemaDefinition(old)},
		serialization.BackwardTransitive,
	)
	var compatErr CompatibilityError
	if !errors.As(err, &compatErr) {
		t.Fatalf("expected CompatibilityError, got %v", err)
	}
}
