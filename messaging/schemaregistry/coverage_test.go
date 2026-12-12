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

func TestSchemaNotFoundErrorString(t *testing.T) {
	err := SchemaNotFoundError{Subject: "subj", SchemaID: 7}
	if err.Error() != "schema not found for subject subj and id 7 on schema registry" {
		t.Fatalf("Error() = %q", err.Error())
	}
}

func TestUnsupportedSchemaProviderErrorString(t *testing.T) {
	err := UnsupportedSchemaProviderError{TypeName: "PROTOBUF"}
	if err.Error() != "schema provider not supported: PROTOBUF" {
		t.Fatalf("Error() = %q", err.Error())
	}
}

func TestConnectionErrorStringAndUnwrap(t *testing.T) {
	cause := errors.New("boom")
	err := ConnectionError{Cause: cause}
	if err.Error() != "failed to test schema registry connection. check all the properties before trying again" {
		t.Fatalf("Error() = %q", err.Error())
	}
	if !errors.Is(err, cause) {
		t.Fatal("ConnectionError should unwrap to its cause")
	}
}

func TestUnsupportedCompatibilityModeErrorString(t *testing.T) {
	err := UnsupportedCompatibilityModeError{Mode: "weird"}
	if err.Error() != "unsupported schema compatibility mode: weird" {
		t.Fatalf("Error() = %q", err.Error())
	}
}

func TestWithLoggerOption(t *testing.T) {
	c := Config{}
	WithLogger(logging.Noop)(&c)
	if c.logger == nil {
		t.Fatal("logger not set")
	}
}

func TestBuildConfluentConfigBasicAuth(t *testing.T) {
	cfg := buildConfluentConfig("http://localhost:8081", map[string]string{"schema.registry.basic.auth.user.info": "user:pass"})
	if cfg == nil {
		t.Fatal("config should not be nil")
	}
}

func TestBuildConfluentConfigPlain(t *testing.T) {
	cfg := buildConfluentConfig("http://localhost:8081", nil)
	if cfg == nil {
		t.Fatal("config should not be nil")
	}
}

func TestAvroProviderParseError(t *testing.T) {
	if _, err := AVRO().Parse(serialization.SchemaDefinition(`not-json`)); err == nil {
		t.Fatal("expected parse error")
	}
}

func TestParseAvroPrimitive(t *testing.T) {
	parsed, err := parseAvro(serialization.SchemaDefinition(`"string"`))
	if err != nil {
		t.Fatalf("parseAvro() error = %v", err)
	}
	if parsed.SchemaType() != serialization.SchemaType("string") {
		t.Fatalf("SchemaType() = %q, want %q", parsed.SchemaType(), "string")
	}
}

func TestSubjectNameUnknownStrategy(t *testing.T) {
	var strategy SubjectNameStrategy // zero value
	if got := strategy.SubjectName(messaging.Endpoint("ep"), "T"); got != "" {
		t.Fatalf("SubjectName() = %q, want empty", got)
	}
}

func TestImplCheckConnectionOK(t *testing.T) {
	client := newFakeClient()
	impl := newImpl(client, true, false, EndpointNameStrategy)

	if err := impl.checkConnection(); err != nil {
		t.Fatalf("checkConnection() error = %v", err)
	}
}

func TestImplGetParsedSchemaSubjectsError(t *testing.T) {
	client := newFakeClient()
	client.getSubjectsAndVersionsByID = func(int) ([]cschemaregistry.SubjectAndVersion, error) {
		return nil, errors.New("boom")
	}
	impl := newImpl(client, true, false, EndpointNameStrategy)

	if _, err := impl.GetParsedSchema(context.Background(), messaging.Endpoint("test-endpoint"), 123); err == nil {
		t.Fatal("expected error")
	}
}

func TestUpdateCompatibilityUnknownMode(t *testing.T) {
	client := newFakeClient()
	impl := newImpl(client, true, false, EndpointNameStrategy)

	// Should not panic and should not call the client for an unknown mode.
	impl.updateCompatibility("subject", serialization.SchemaCompatibilityMode("unknown"))
	if len(client.updatedSubjects) != 0 {
		t.Fatal("UpdateCompatibility should not be called for an unknown mode")
	}
}
