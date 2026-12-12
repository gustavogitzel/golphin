package messaging

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/messaging"
	msgs "github.com/gustavogitzel/golphin/messaging/serialization"
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/avro"
)

type testAggregateID string

func (id testAggregateID) String() string { return string(id) }

type testCommand struct {
	aggregateID golphin.AggregateID
	commandID   commandbus.CommandID
	createdOn   time.Time
}

func (c testCommand) AggregateID() golphin.AggregateID { return c.aggregateID }
func (c testCommand) CommandID() commandbus.CommandID  { return c.commandID }
func (c testCommand) CreatedOn() time.Time             { return c.createdOn }
func (c testCommand) Metadata() map[string]string      { return nil }

// wireCommand is the Avro representation of testCommand (its fields are
// unexported, so the converter projects to/from this tagged DTO).
type wireCommand struct {
	ID string `avro:"id"`
}

const testCommandSchema = `{"type":"record","name":"TestCommand","fields":[{"name":"id","type":"string"}]}`

func newCommandConverters(t *testing.T) *avro.ConverterRegistry {
	t.Helper()
	reg, err := avro.NewSchemaVersionRegistry(
		"1",
		serialization.FullTransitive,
		map[serialization.SchemaVersion]string{"1": testCommandSchema},
	)
	if err != nil {
		t.Fatalf("schema registry: %v", err)
	}
	conv := avro.NewConverter[testCommand, wireCommand](
		func(c testCommand) wireCommand { return wireCommand{ID: c.aggregateID.String()} },
		func(w wireCommand) testCommand {
			return testCommand{
				aggregateID: testAggregateID(w.ID),
				commandID:   commandbus.NewCommandID(),
				createdOn:   time.Now(),
			}
		},
		reg,
	)
	registry := avro.NewConverterRegistry()
	if err := registry.Register(conv); err != nil {
		t.Fatalf("register: %v", err)
	}
	return registry
}

func serializeCommand(t *testing.T, converters *avro.ConverterRegistry, cmd testCommand) messaging.Message {
	t.Helper()
	data, err := avro.NewSerializerProvider(avro.BinaryEncoder{}, converters).Serialize(context.Background(), cmd)
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	return msgs.SerializedMessage(
		messaging.NewSimpleMessageReference("cmd1", "order:1"),
		data,
		messaging.NewMessageHeaders(),
		time.Now(),
	)
}

type stubSerializer struct {
	data serialization.SerializedData
	err  error
}

func (s stubSerializer) Serialize(context.Context, any) (serialization.SerializedData, error) {
	return s.data, s.err
}

type stubPublisher struct {
	published []messaging.Message
	err       error
}

func (p *stubPublisher) ID() messaging.MessagePublisherID { return "p" }
func (p *stubPublisher) Client() messaging.MessagePublisherClient {
	return nil
}
func (p *stubPublisher) Endpoints() []messaging.Endpoint { return nil }
func (p *stubPublisher) Publish(_ context.Context, msg messaging.Message) error {
	p.published = append(p.published, msg)
	return p.err
}

type stubHandlerRegistry struct {
	handled []commandbus.HandledCommand
	result  any
	err     error
}

func (r *stubHandlerRegistry) Handle(_ context.Context, c commandbus.HandledCommand) (any, error) {
	r.handled = append(r.handled, c)
	return r.result, r.err
}

func TestMessagingCommandDispatcherDispatch(t *testing.T) {
	serializer := stubSerializer{data: serialization.SerializedData{Data: []byte("p"), Encoding: serialization.JSON, Provider: serialization.JACKSON}}
	publisher := &stubPublisher{}
	d := NewMessagingCommandDispatcher(serializer, publisher)

	command := testCommand{aggregateID: testAggregateID("1"), commandID: commandbus.NewCommandID(), createdOn: time.Now()}
	dispatched := commandbus.DispatchedCommand{
		Command:           command,
		DispatchedOn:      time.Now(),
		AggregateMetadata: golphin.AggregateMetadata{Name: "order", IDType: reflect.TypeOf(testAggregateID(""))},
	}

	if err := d.Dispatch(context.Background(), dispatched); err != nil {
		t.Fatalf("dispatch: %v", err)
	}

	if len(publisher.published) != 1 {
		t.Fatalf("published = %d, want 1", len(publisher.published))
	}
	msg := publisher.published[0]
	if msg.Ref.Key() != messaging.MessageKey("order:1") {
		t.Fatalf("key = %q, want order:1", msg.Ref.Key())
	}
	if string(msg.Payload) != "p" {
		t.Fatalf("payload = %q, want p", msg.Payload)
	}
	h, ok := msg.Headers.Get(AggregateIDHeader)
	if !ok || h.Value != "order:1" {
		t.Fatalf("aggregate id header = %+v, want order:1", h)
	}
}

func TestMessagingCommandDispatcherDispatchAndReturn(t *testing.T) {
	d := NewMessagingCommandDispatcher(stubSerializer{}, &stubPublisher{})
	if _, err := d.DispatchAndReturn(context.Background(), commandbus.DispatchedCommand{}); err == nil {
		t.Fatal("expected error for dispatchAndReturn")
	}
}

func TestMessagingCommandHandlerHandle(t *testing.T) {
	aggregateRegistry, err := golphin.NewAggregateRegistry(
		golphin.Register("order", func(string) testAggregateID { return testAggregateID("") }),
	)
	if err != nil {
		t.Fatalf("aggregate registry: %v", err)
	}

	converters := newCommandConverters(t)
	registry := &stubHandlerRegistry{}
	handler := NewMessagingCommandHandler(registry, aggregateRegistry, avro.NewDeserializerProvider(avro.BinaryEncoder{}, converters))

	msg := serializeCommand(t, converters, testCommand{aggregateID: testAggregateID("1"), commandID: commandbus.NewCommandID(), createdOn: time.Now()})

	if err := handler.Handle(context.Background(), msg); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if len(registry.handled) != 1 {
		t.Fatalf("handled = %d, want 1", len(registry.handled))
	}
}

func TestMessagingCommandHandlerDeserializeError(t *testing.T) {
	aggregateRegistry, _ := golphin.NewAggregateRegistry(
		golphin.Register("order", func(string) testAggregateID { return testAggregateID("") }),
	)
	handler := NewMessagingCommandHandler(&stubHandlerRegistry{}, aggregateRegistry, avro.NewDeserializerProvider(avro.BinaryEncoder{}, newCommandConverters(t)))

	data := serialization.SerializedData{
		Data:       []byte{},
		Encoding:   serialization.BINARY,
		Provider:   serialization.AVRO,
		SchemaType: "UnknownCommand",
	}
	msg := msgs.SerializedMessage(messaging.NewSimpleMessageReference("1", "k"), data, messaging.NewMessageHeaders(), time.Now())

	if err := handler.Handle(context.Background(), msg); err == nil {
		t.Fatal("expected deserialize error")
	}
}
