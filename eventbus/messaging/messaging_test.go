package messaging

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/messaging"
	msgs "github.com/gustavogitzel/golphin/messaging/serialization"
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/avro"
)

type testAggregateID string

func (id testAggregateID) String() string { return string(id) }

type testEvent struct {
	aggregateID golphin.AggregateID
	eventID     golphin.EventID
	occurredOn  time.Time
}

func (e testEvent) AggregateID() golphin.AggregateID { return e.aggregateID }
func (e testEvent) EventID() golphin.EventID         { return e.eventID }
func (e testEvent) OccurredOn() time.Time            { return e.occurredOn }
func (e testEvent) Metadata() map[string]string      { return nil }

func newTestEvent() testEvent {
	return testEvent{
		aggregateID: testAggregateID("1"),
		eventID:     golphin.NewEventID(),
		occurredOn:  time.Now(),
	}
}

// wireEvent is the Avro representation of testEvent (its fields are unexported,
// so the converter projects to/from this tagged DTO).
type wireEvent struct {
	ID string `avro:"id"`
}

const testEventSchema = `{"type":"record","name":"TestEvent","fields":[{"name":"id","type":"string"}]}`

func newEventConverters(t *testing.T) *avro.ConverterRegistry {
	t.Helper()
	reg, err := avro.NewSchemaVersionRegistry(
		"1",
		serialization.FullTransitive,
		map[serialization.SchemaVersion]string{"1": testEventSchema},
	)
	if err != nil {
		t.Fatalf("schema registry: %v", err)
	}
	conv := avro.NewConverter[testEvent, wireEvent](
		func(e testEvent) wireEvent { return wireEvent{ID: e.aggregateID.String()} },
		func(w wireEvent) testEvent { return testEvent{aggregateID: testAggregateID(w.ID)} },
		reg,
	)
	registry := avro.NewConverterRegistry()
	if err := registry.Register(conv); err != nil {
		t.Fatalf("register: %v", err)
	}
	return registry
}

func serializeEvent(t *testing.T, converters *avro.ConverterRegistry, event testEvent, ts time.Time) messaging.Message {
	t.Helper()
	data, err := avro.NewSerializerProvider(avro.BinaryEncoder{}, converters).Serialize(context.Background(), event)
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	return msgs.SerializedMessage(
		messaging.NewSimpleMessageReference("1", "order:1"),
		data,
		messaging.NewMessageHeaders(),
		ts,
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
	handled []eventbus.HandledEvent
	err     error
}

func (r *stubHandlerRegistry) Handle(_ context.Context, e eventbus.HandledEvent) error {
	r.handled = append(r.handled, e)
	return r.err
}

func TestMessagingEventDispatcherDispatch(t *testing.T) {
	serializer := stubSerializer{data: serialization.SerializedData{Data: []byte("p"), Encoding: serialization.JSON, Provider: serialization.JACKSON}}
	publisher := &stubPublisher{}
	d := NewMessagingEventDispatcher(serializer, publisher)

	event := newTestEvent()
	dispatched := eventbus.DispatchedEvent{
		Event:        event,
		DispatchedOn: time.Now(),
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "1"},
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
	if msg.Ref.ID() != messaging.MessageID(event.EventID()) {
		t.Fatalf("id = %q, want %q", msg.Ref.ID(), event.EventID())
	}
	if string(msg.Payload) != "p" {
		t.Fatalf("payload = %q, want p", msg.Payload)
	}
	if !msg.Timestamp.Equal(event.OccurredOn()) {
		t.Fatalf("timestamp = %v, want %v", msg.Timestamp, event.OccurredOn())
	}
	h, ok := msg.Headers.Get(AggregateIDHeader)
	if !ok || h.Value != "order:1" {
		t.Fatalf("aggregate id header = %+v, want order:1", h)
	}
}

func TestMessagingEventDispatcherSerializeError(t *testing.T) {
	d := NewMessagingEventDispatcher(stubSerializer{err: errors.New("boom")}, &stubPublisher{})

	dispatched := eventbus.DispatchedEvent{
		Event:        newTestEvent(),
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "1"},
	}
	if err := d.Dispatch(context.Background(), dispatched); err == nil {
		t.Fatal("expected serialize error to propagate")
	}
}

func TestMessagingEventHandlerHandle(t *testing.T) {
	aggregateRegistry, err := golphin.NewAggregateRegistry(
		golphin.Register("order", func(string) testAggregateID { return testAggregateID("") }),
	)
	if err != nil {
		t.Fatalf("aggregate registry: %v", err)
	}

	converters := newEventConverters(t)
	registry := &stubHandlerRegistry{}
	handler := NewMessagingEventHandler(registry, aggregateRegistry, avro.NewDeserializerProvider(avro.BinaryEncoder{}, converters))

	occurredAt := time.Now()
	msg := serializeEvent(t, converters, newTestEvent(), occurredAt)

	if err := handler.Handle(context.Background(), msg); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if len(registry.handled) != 1 {
		t.Fatalf("handled = %d, want 1", len(registry.handled))
	}
	if got := registry.handled[0].Dispatched.AggregateKey; got != (golphin.AggregateKey{AggregateType: "order", AggregateID: "1"}) {
		t.Fatalf("aggregate key = %+v, want order:1", got)
	}
	if !registry.handled[0].Dispatched.DispatchedOn.Equal(occurredAt) {
		t.Fatalf("dispatched on = %v, want %v", registry.handled[0].Dispatched.DispatchedOn, occurredAt)
	}
}

func TestMessagingEventHandlerDeserializeError(t *testing.T) {
	aggregateRegistry, _ := golphin.NewAggregateRegistry(
		golphin.Register("order", func(string) testAggregateID { return testAggregateID("") }),
	)
	handler := NewMessagingEventHandler(&stubHandlerRegistry{}, aggregateRegistry, avro.NewDeserializerProvider(avro.BinaryEncoder{}, newEventConverters(t)))

	data := serialization.SerializedData{
		Data:       []byte{},
		Encoding:   serialization.BINARY,
		Provider:   serialization.AVRO,
		SchemaType: "UnknownEvent",
	}
	msg := msgs.SerializedMessage(messaging.NewSimpleMessageReference("1", "k"), data, messaging.NewMessageHeaders(), time.Now())

	if err := handler.Handle(context.Background(), msg); err == nil {
		t.Fatal("expected deserialize error")
	}
}

// Compile-time interface compliance.
var (
	_ eventbus.EventDispatcher         = (*MessagingEventDispatcher)(nil)
	_ messaging.MessageConsumerHandler = (*MessagingEventHandler)(nil)
)
