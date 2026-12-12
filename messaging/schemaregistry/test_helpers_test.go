package schemaregistry

import (
	"context"
	"testing"
	"time"

	cschemaregistry "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"

	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/serialization"
)

// fakeClient implements schemaRegistryClient, recording every call.
type fakeClient struct {
	register                   func(subject string, schema cschemaregistry.SchemaInfo, normalize bool) (int, error)
	getID                      func(subject string, schema cschemaregistry.SchemaInfo, normalize bool) (int, error)
	getBySubjectAndID          func(subject string, id int) (cschemaregistry.SchemaInfo, error)
	getSubjectsAndVersionsByID func(id int) ([]cschemaregistry.SubjectAndVersion, error)
	updateCompatibility        func(subject string, update cschemaregistry.Compatibility) (cschemaregistry.Compatibility, error)
	getDefaultCompatibility    func() (cschemaregistry.Compatibility, error)
	close                      func() error

	registeredSubjects   []string
	registeredSchemas    []cschemaregistry.SchemaInfo
	registeredNormalize  []bool
	getIDSubjects        []string
	updatedSubjects      []string
	updatedCompatibility []cschemaregistry.Compatibility
	closed               bool
}

func newFakeClient() *fakeClient {
	return &fakeClient{
		register:                   func(string, cschemaregistry.SchemaInfo, bool) (int, error) { return 0, nil },
		getID:                      func(string, cschemaregistry.SchemaInfo, bool) (int, error) { return 0, nil },
		getBySubjectAndID:          func(string, int) (cschemaregistry.SchemaInfo, error) { return cschemaregistry.SchemaInfo{}, nil },
		getSubjectsAndVersionsByID: func(int) ([]cschemaregistry.SubjectAndVersion, error) { return nil, nil },
		updateCompatibility:        func(string, cschemaregistry.Compatibility) (cschemaregistry.Compatibility, error) { return 0, nil },
		getDefaultCompatibility:    func() (cschemaregistry.Compatibility, error) { return 0, nil },
		close:                      func() error { return nil },
	}
}

func (c *fakeClient) Register(subject string, schema cschemaregistry.SchemaInfo, normalize bool) (int, error) {
	c.registeredSubjects = append(c.registeredSubjects, subject)
	c.registeredSchemas = append(c.registeredSchemas, schema)
	c.registeredNormalize = append(c.registeredNormalize, normalize)
	return c.register(subject, schema, normalize)
}

func (c *fakeClient) GetID(subject string, schema cschemaregistry.SchemaInfo, normalize bool) (int, error) {
	c.getIDSubjects = append(c.getIDSubjects, subject)
	return c.getID(subject, schema, normalize)
}

func (c *fakeClient) GetBySubjectAndID(subject string, id int) (cschemaregistry.SchemaInfo, error) {
	return c.getBySubjectAndID(subject, id)
}

func (c *fakeClient) GetSubjectsAndVersionsByID(id int) ([]cschemaregistry.SubjectAndVersion, error) {
	return c.getSubjectsAndVersionsByID(id)
}

func (c *fakeClient) UpdateCompatibility(subject string, update cschemaregistry.Compatibility) (cschemaregistry.Compatibility, error) {
	c.updatedSubjects = append(c.updatedSubjects, subject)
	c.updatedCompatibility = append(c.updatedCompatibility, update)
	return c.updateCompatibility(subject, update)
}

func (c *fakeClient) GetDefaultCompatibility() (cschemaregistry.Compatibility, error) {
	return c.getDefaultCompatibility()
}

func (c *fakeClient) Close() error {
	c.closed = true
	return c.close()
}

// fakeSchemaRegistry implements SchemaRegistry for the middleware tests.
type fakeSchemaRegistry struct {
	getSchemaIDFn     func(ctx context.Context, endpoint messaging.Endpoint, definition serialization.SchemaDefinition, provider SchemaProvider, mode serialization.SchemaCompatibilityMode) (int, error)
	getParsedSchemaFn func(ctx context.Context, endpoint messaging.Endpoint, schemaID int) (ParsedSchema, error)
	closeFn           func() error
}

func (f *fakeSchemaRegistry) GetSchemaID(ctx context.Context, endpoint messaging.Endpoint, definition serialization.SchemaDefinition, provider SchemaProvider, mode serialization.SchemaCompatibilityMode) (int, error) {
	return f.getSchemaIDFn(ctx, endpoint, definition, provider, mode)
}

func (f *fakeSchemaRegistry) GetParsedSchema(ctx context.Context, endpoint messaging.Endpoint, schemaID int) (ParsedSchema, error) {
	return f.getParsedSchemaFn(ctx, endpoint, schemaID)
}

func (f *fakeSchemaRegistry) Close() error { return f.closeFn() }

// runMessageMiddleware invokes mw wrapping a passthrough next and returns the
// decorated message.
func runMessageMiddleware(mw messaging.MessageMiddleware, msg messaging.Message) (messaging.Message, error) {
	next := messaging.MessageFunc(func(_ context.Context, _ messaging.Endpoint, m messaging.Message) (messaging.Message, error) {
		return m, nil
	})
	return mw(next)(context.Background(), "test-endpoint", msg)
}

func testMessage(payload []byte, headers ...messaging.MessageHeader) messaging.Message {
	return messaging.Message{
		Ref:       messaging.NewSimpleMessageReference("message-id", "message-key"),
		Payload:   payload,
		Headers:   messaging.NewMessageHeaders(headers...),
		Timestamp: time.Now(),
	}
}

func headerValue(t *testing.T, msg messaging.Message, name string) (string, bool) {
	t.Helper()
	h, ok := msg.Headers.Get(name)
	if !ok {
		return "", false
	}
	return h.Value, true
}
