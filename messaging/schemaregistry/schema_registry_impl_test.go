package schemaregistry

import (
	"context"
	"errors"
	"testing"

	cschemaregistry "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"

	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/serialization"
)

const testDefinition = `{"type":"record","name":"Test","fields":[]}`

func newImpl(client schemaRegistryClient, autoRegister, normalize bool, strategy SubjectNameStrategy) *schemaRegistry {
	return &schemaRegistry{
		client:              client,
		autoRegisterSchemas: autoRegister,
		normalizeSchemas:    normalize,
		subjectNameStrategy: strategy,
		logger:              logging.Noop,
	}
}

func TestImplGetSchemaIDAutoRegister(t *testing.T) {
	client := newFakeClient()
	client.register = func(string, cschemaregistry.SchemaInfo, bool) (int, error) { return 123, nil }
	impl := newImpl(client, true, false, EndpointNameStrategy)

	id, err := impl.GetSchemaID(context.Background(), messaging.Endpoint("test-endpoint"), testDefinition, AVRO(), "")
	if err != nil {
		t.Fatalf("GetSchemaID() error = %v", err)
	}
	if id != 123 {
		t.Fatalf("id = %d, want 123", id)
	}
	if len(client.registeredSubjects) != 1 || client.registeredSubjects[0] != "test-endpoint-value" {
		t.Fatalf("registered subjects = %v, want [test-endpoint-value]", client.registeredSubjects)
	}
	if client.registeredSchemas[0].SchemaType != "AVRO" {
		t.Fatalf("schema type = %q, want AVRO", client.registeredSchemas[0].SchemaType)
	}
	if client.registeredSchemas[0].Schema != testDefinition {
		t.Fatalf("schema = %q, want %q", client.registeredSchemas[0].Schema, testDefinition)
	}
	if client.registeredNormalize[0] != false {
		t.Fatalf("normalize = %v, want false", client.registeredNormalize[0])
	}
}

func TestImplGetSchemaIDNoAutoRegister(t *testing.T) {
	client := newFakeClient()
	client.getID = func(string, cschemaregistry.SchemaInfo, bool) (int, error) { return 456, nil }
	impl := newImpl(client, false, true, EndpointNameStrategy)

	id, err := impl.GetSchemaID(context.Background(), messaging.Endpoint("test-endpoint"), testDefinition, AVRO(), "")
	if err != nil {
		t.Fatalf("GetSchemaID() error = %v", err)
	}
	if id != 456 {
		t.Fatalf("id = %d, want 456", id)
	}
	if len(client.getIDSubjects) != 1 || client.getIDSubjects[0] != "test-endpoint-value" {
		t.Fatalf("getID subjects = %v, want [test-endpoint-value]", client.getIDSubjects)
	}
}

func TestImplGetSchemaIDSubjectStrategies(t *testing.T) {
	cases := []struct {
		strategy SubjectNameStrategy
		want     string
	}{
		{EndpointNameStrategy, "test-endpoint-value"},
		{SchemaNameStrategy, "Test"},
		{EndpointSchemaNameStrategy, "test-endpoint-Test"},
	}
	for _, c := range cases {
		client := newFakeClient()
		impl := newImpl(client, true, false, c.strategy)

		if _, err := impl.GetSchemaID(context.Background(), messaging.Endpoint("test-endpoint"), testDefinition, AVRO(), ""); err != nil {
			t.Fatalf("GetSchemaID() error = %v", err)
		}
		if len(client.registeredSubjects) != 1 || client.registeredSubjects[0] != c.want {
			t.Fatalf("subject = %v, want [%s]", client.registeredSubjects, c.want)
		}
	}
}

func TestImplGetSchemaIDUpdatesCompatibility(t *testing.T) {
	client := newFakeClient()
	impl := newImpl(client, true, false, EndpointNameStrategy)

	if _, err := impl.GetSchemaID(context.Background(), messaging.Endpoint("test-endpoint"), testDefinition, AVRO(), serialization.FullTransitive); err != nil {
		t.Fatalf("GetSchemaID() error = %v", err)
	}
	if len(client.updatedSubjects) != 1 || client.updatedSubjects[0] != "test-endpoint-value" {
		t.Fatalf("updated subjects = %v, want [test-endpoint-value]", client.updatedSubjects)
	}
	if len(client.updatedCompatibility) != 1 || client.updatedCompatibility[0] != cschemaregistry.FullTransitive {
		t.Fatalf("updated compatibility = %v, want [FullTransitive]", client.updatedCompatibility)
	}
}

func TestImplGetParsedSchema(t *testing.T) {
	client := newFakeClient()
	client.getSubjectsAndVersionsByID = func(int) ([]cschemaregistry.SubjectAndVersion, error) {
		return []cschemaregistry.SubjectAndVersion{{Subject: "some-subject", Version: 1}}, nil
	}
	client.getBySubjectAndID = func(subject string, id int) (cschemaregistry.SchemaInfo, error) {
		return cschemaregistry.SchemaInfo{Schema: testDefinition, SchemaType: "AVRO"}, nil
	}
	impl := newImpl(client, true, false, EndpointNameStrategy)

	parsed, err := impl.GetParsedSchema(context.Background(), messaging.Endpoint("test-endpoint"), 123)
	if err != nil {
		t.Fatalf("GetParsedSchema() error = %v", err)
	}
	if parsed.SchemaType() != serialization.SchemaType("Test") {
		t.Fatalf("SchemaType() = %q, want %q", parsed.SchemaType(), "Test")
	}
}

func TestImplGetParsedSchemaNotFound(t *testing.T) {
	client := newFakeClient()
	client.getSubjectsAndVersionsByID = func(int) ([]cschemaregistry.SubjectAndVersion, error) {
		return nil, nil
	}
	impl := newImpl(client, true, false, EndpointNameStrategy)

	_, err := impl.GetParsedSchema(context.Background(), messaging.Endpoint("test-endpoint"), 123)
	var notFound SchemaNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("err = %v, want SchemaNotFoundError", err)
	}
}

func TestImplCheckConnectionError(t *testing.T) {
	client := newFakeClient()
	client.getDefaultCompatibility = func() (cschemaregistry.Compatibility, error) {
		return 0, errors.New("connection refused")
	}
	impl := newImpl(client, true, false, EndpointNameStrategy)

	err := impl.checkConnection()
	var connErr ConnectionError
	if !errors.As(err, &connErr) {
		t.Fatalf("err = %v, want ConnectionError", err)
	}
}

func TestImplClose(t *testing.T) {
	client := newFakeClient()
	impl := newImpl(client, true, false, EndpointNameStrategy)

	if err := impl.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if !client.closed {
		t.Fatal("client was not closed")
	}
}

func TestCompatibilityMapping(t *testing.T) {
	cases := []struct {
		mode serialization.SchemaCompatibilityMode
		want cschemaregistry.Compatibility
	}{
		{serialization.BackwardTransitive, cschemaregistry.BackwardTransitive},
		{serialization.ForwardTransitive, cschemaregistry.ForwardTransitive},
		{serialization.FullTransitive, cschemaregistry.FullTransitive},
	}
	for _, c := range cases {
		got, err := compatibility(c.mode)
		if err != nil {
			t.Fatalf("compatibility(%q) error = %v", c.mode, err)
		}
		if got != c.want {
			t.Fatalf("compatibility(%q) = %v, want %v", c.mode, got, c.want)
		}
	}
}

func TestCompatibilityUnknown(t *testing.T) {
	if _, err := compatibility(serialization.SchemaCompatibilityMode("unknown")); err == nil {
		t.Fatal("expected error for unknown compatibility mode")
	}
}

func TestParseSchemaInfoNonAvro(t *testing.T) {
	parsed, err := parseSchemaInfo(cschemaregistry.SchemaInfo{Schema: `{}`, SchemaType: "JSON"})
	if err != nil {
		t.Fatalf("parseSchemaInfo() error = %v", err)
	}
	if parsed.TypeName() != "JSON" {
		t.Fatalf("TypeName() = %q, want %q", parsed.TypeName(), "JSON")
	}
}
