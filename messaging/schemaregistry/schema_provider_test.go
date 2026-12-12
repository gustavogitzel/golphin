package schemaregistry

import (
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
)

func TestAvroProviderMetadata(t *testing.T) {
	provider := AVRO()

	if provider.TypeName() != "AVRO" {
		t.Fatalf("TypeName() = %q, want %q", provider.TypeName(), "AVRO")
	}
	if provider.Provider() != serialization.AVRO {
		t.Fatalf("Provider() = %q, want %q", provider.Provider(), serialization.AVRO)
	}
	if provider.Encoding() != serialization.BINARY {
		t.Fatalf("Encoding() = %q, want %q", provider.Encoding(), serialization.BINARY)
	}
}

func TestAvroProviderParse(t *testing.T) {
	definition := serialization.SchemaDefinition(`{"type":"record","name":"Test","fields":[]}`)

	parsed, err := AVRO().Parse(definition)
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	if parsed.TypeName() != "AVRO" {
		t.Fatalf("TypeName() = %q, want %q", parsed.TypeName(), "AVRO")
	}
	if parsed.SchemaType() != serialization.SchemaType("Test") {
		t.Fatalf("SchemaType() = %q, want %q", parsed.SchemaType(), "Test")
	}
	// The canonical definition must round-trip to the same schema type.
	reparsed, err := parseAvro(parsed.SchemaDefinition())
	if err != nil {
		t.Fatalf("re-parse of canonical definition error = %v", err)
	}
	if reparsed.SchemaType() != serialization.SchemaType("Test") {
		t.Fatalf("re-parsed SchemaType() = %q, want %q", reparsed.SchemaType(), "Test")
	}
}

func TestSchemaProviderByTypeName(t *testing.T) {
	cases := []struct {
		typeName string
		wantOK   bool
	}{
		{"AVRO", true},
		{"unknown-type", false},
		{"", false},
	}
	for _, c := range cases {
		provider, ok := SchemaProviderByTypeName(c.typeName)
		if ok != c.wantOK {
			t.Fatalf("SchemaProviderByTypeName(%q) ok = %v, want %v", c.typeName, ok, c.wantOK)
		}
		if c.wantOK && provider.TypeName() != c.typeName {
			t.Fatalf("SchemaProviderByTypeName(%q) = %q, want %q", c.typeName, provider.TypeName(), c.typeName)
		}
	}
}

func TestSchemaProviderBy(t *testing.T) {
	cases := []struct {
		provider serialization.Provider
		encoding serialization.Encoding
		wantOK   bool
	}{
		{serialization.AVRO, serialization.BINARY, true},
		{serialization.AVRO, serialization.JSON, false},
		{serialization.JACKSON, serialization.BINARY, false},
		{serialization.JACKSON, serialization.JSON, false},
	}
	for _, c := range cases {
		if _, ok := SchemaProviderBy(c.provider, c.encoding); ok != c.wantOK {
			t.Fatalf("SchemaProviderBy(%q, %q) ok = %v, want %v", c.provider, c.encoding, ok, c.wantOK)
		}
	}
}
