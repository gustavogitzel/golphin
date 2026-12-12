package schemaregistry

import (
	"testing"
)

func TestNewSchemaRegistryRequiresBaseURL(t *testing.T) {
	_, err := NewSchemaRegistry(
		WithAutoRegisterSchemas(true),
		WithNormalizeSchemas(false),
		WithSubjectNameStrategy(EndpointNameStrategy),
	)
	if err == nil || err.Error() != "base url must be configured" {
		t.Fatalf("err = %v, want %q", err, "base url must be configured")
	}
}

func TestNewSchemaRegistryRequiresSubjectNameStrategy(t *testing.T) {
	_, err := NewSchemaRegistry(
		WithBaseURL("http://localhost:8081"),
		WithAutoRegisterSchemas(true),
		WithNormalizeSchemas(false),
	)
	if err == nil || err.Error() != "subject name strategy must be configured" {
		t.Fatalf("err = %v, want %q", err, "subject name strategy must be configured")
	}
}

func TestNewSchemaRegistryBuildsImpl(t *testing.T) {
	sr, err := NewSchemaRegistry(
		WithBaseURL("http://localhost:8081"),
		WithAutoRegisterSchemas(true),
		WithNormalizeSchemas(false),
		WithSubjectNameStrategy(EndpointSchemaNameStrategy),
		WithProperties(map[string]string{"k": "v"}),
		WithCheckConnectionOnInit(false),
	)
	if err != nil {
		t.Fatalf("NewSchemaRegistry() error = %v", err)
	}
	impl, ok := sr.(*schemaRegistry)
	if !ok {
		t.Fatalf("NewSchemaRegistry() = %T, want *schemaRegistry", sr)
	}
	if !impl.autoRegisterSchemas {
		t.Fatal("autoRegisterSchemas = false, want true")
	}
	if impl.normalizeSchemas {
		t.Fatal("normalizeSchemas = true, want false")
	}
	if impl.subjectNameStrategy != EndpointSchemaNameStrategy {
		t.Fatalf("subjectNameStrategy = %v, want %v", impl.subjectNameStrategy, EndpointSchemaNameStrategy)
	}
}

func TestNewSchemaRegistryDefaults(t *testing.T) {
	sr, err := NewSchemaRegistry(
		WithBaseURL("http://localhost:8081"),
		WithSubjectNameStrategy(EndpointNameStrategy),
		WithCheckConnectionOnInit(false),
	)
	if err != nil {
		t.Fatalf("NewSchemaRegistry() error = %v", err)
	}
	impl := sr.(*schemaRegistry)
	if impl.autoRegisterSchemas {
		t.Fatal("autoRegisterSchemas default = true, want false")
	}
	if impl.normalizeSchemas {
		t.Fatal("normalizeSchemas default = true, want false")
	}
}
