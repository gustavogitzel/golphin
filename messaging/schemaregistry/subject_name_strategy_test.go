package schemaregistry

import (
	"testing"

	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/serialization"
)

func TestEndpointNameStrategySubjectName(t *testing.T) {
	endpoint := messaging.Endpoint("test-endpoint")

	got := EndpointNameStrategy.SubjectName(endpoint, serialization.SchemaType("TestSchema"))
	if got != "test-endpoint-value" {
		t.Fatalf("subject = %q, want %q", got, "test-endpoint-value")
	}
}

func TestEndpointNameStrategyIgnoresSchemaType(t *testing.T) {
	endpoint := messaging.Endpoint("my-endpoint")

	a := EndpointNameStrategy.SubjectName(endpoint, serialization.SchemaType("Schema1"))
	b := EndpointNameStrategy.SubjectName(endpoint, serialization.SchemaType("Schema2"))

	if a != "my-endpoint-value" || b != "my-endpoint-value" {
		t.Fatalf("subjects = %q, %q, want %q, %q", a, b, "my-endpoint-value", "my-endpoint-value")
	}
}

func TestSchemaNameStrategySubjectName(t *testing.T) {
	got := SchemaNameStrategy.SubjectName(messaging.Endpoint("test-endpoint"), serialization.SchemaType("TestSchema"))
	if got != "TestSchema" {
		t.Fatalf("subject = %q, want %q", got, "TestSchema")
	}
}

func TestEndpointSchemaNameStrategySubjectName(t *testing.T) {
	endpoint := messaging.Endpoint("test-endpoint")

	got := EndpointSchemaNameStrategy.SubjectName(endpoint, serialization.SchemaType("TestSchema"))
	if got != "test-endpoint-TestSchema" {
		t.Fatalf("subject = %q, want %q", got, "test-endpoint-TestSchema")
	}
}

func TestEndpointSchemaNameStrategyCombinations(t *testing.T) {
	endpoint1 := messaging.Endpoint("endpoint1")
	endpoint2 := messaging.Endpoint("endpoint2")

	cases := []struct {
		endpoint   messaging.Endpoint
		schemaType serialization.SchemaType
		want       string
	}{
		{endpoint1, "Schema1", "endpoint1-Schema1"},
		{endpoint1, "Schema2", "endpoint1-Schema2"},
		{endpoint2, "Schema1", "endpoint2-Schema1"},
		{endpoint2, "Schema2", "endpoint2-Schema2"},
	}
	for _, c := range cases {
		if got := EndpointSchemaNameStrategy.SubjectName(c.endpoint, c.schemaType); got != c.want {
			t.Fatalf("subject(%q, %q) = %q, want %q", c.endpoint, c.schemaType, got, c.want)
		}
	}
}

func TestSubjectNameStrategyString(t *testing.T) {
	cases := []struct {
		strategy SubjectNameStrategy
		want     string
	}{
		{EndpointNameStrategy, "ENDPOINT_NAME"},
		{SchemaNameStrategy, "SCHEMA_NAME"},
		{EndpointSchemaNameStrategy, "ENDPOINT_SCHEMA_NAME"},
		{subjectNameStrategyUnknown, "UNKNOWN"},
	}
	for _, c := range cases {
		if got := c.strategy.String(); got != c.want {
			t.Fatalf("String() = %q, want %q", got, c.want)
		}
	}
}
