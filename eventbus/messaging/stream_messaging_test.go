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

const testEventStreamSchema = `{"type":"array","items":{"type":"record","name":"TestEvent","fields":[{"name":"id","type":"string"}]}}`

func newEventStreamConverters(t *testing.T) *avro.ConverterRegistry {
	t.Helper()
	reg, err := avro.NewSchemaVersionRegistry(
		"1",
		serialization.FullTransitive,
		map[serialization.SchemaVersion]string{"1": testEventStreamSchema},
	)
	if err != nil {
		t.Fatalf("schema registry: %v", err)
	}
	conv := avro.NewConverter[[]testEvent, []wireEvent](
		func(events []testEvent) []wireEvent {
			out := make([]wireEvent, len(events))
			for i, e := range events {
				out[i] = wireEvent{ID: e.aggregateID.String()}
			}
			return out
		},
		func(wires []wireEvent) []testEvent {
			out := make([]testEvent, len(wires))
			for i, w := range wires {
				out[i] = testEvent{aggregateID: testAggregateID(w.ID)}
			}
			return out
		},
		reg,
	)
	registry := avro.NewConverterRegistry()
	if err := registry.Register(conv); err != nil {
		t.Fatalf("register: %v", err)
	}
	return registry
}

func serializeEventStream(t *testing.T, converters *avro.ConverterRegistry, events []testEvent, headers messaging.MessageHeaders, ts time.Time) messaging.Message {
	t.Helper()
	data, err := avro.NewCollectionSerializerProvider(avro.BinaryEncoder{}, converters).SerializeCollection(context.Background(), events)
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	return msgs.SerializedMessage(
		messaging.NewSimpleMessageReference("order:1:1", "order:1"),
		data,
		headers,
		ts,
	)
}

type stubCollectionSerializer struct {
	data serialization.SerializedData
	err  error
}

func (s stubCollectionSerializer) SerializeCollection(context.Context, any) (serialization.SerializedData, error) {
	return s.data, s.err
}

type stubStreamHandlerRegistry struct {
	handled []eventbus.HandledEventStreamVersion[testAggregateID, testEvent]
	err     error
}

func (r *stubStreamHandlerRegistry) Handle(_ context.Context, esv eventbus.HandledEventStreamVersion[testAggregateID, testEvent]) error {
	r.handled = append(r.handled, esv)
	return r.err
}

func versionHeader() messaging.MessageHeaders {
	return messaging.NewMessageHeaders(messaging.MessageHeader{Name: AggregateVersionHeader, Value: "1"})
}

func TestMessagingEventStreamDispatcherDispatch(t *testing.T) {
	serializer := stubCollectionSerializer{data: serialization.SerializedData{Data: []byte("p"), Encoding: serialization.JSON, Provider: serialization.JACKSON}}
	publisher := &stubPublisher{}
	d := NewMessagingEventStreamDispatcher[testAggregateID, testEvent](serializer, publisher)

	events := []testEvent{newTestEvent()}
	dispatched := eventbus.DispatchedEventStreamVersion[testAggregateID, testEvent]{
		EventStreamVersion: golphin.EventStreamVersion[testAggregateID, testEvent]{
			AggregateID: testAggregateID("1"),
			Version:     golphin.StartVersion,
			Events:      events,
		},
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
	if msg.Ref.ID() != messaging.MessageID("order:1:1") {
		t.Fatalf("id = %q, want order:1:1", msg.Ref.ID())
	}
	idHeader, ok := msg.Headers.Get(AggregateIDHeader)
	if !ok || idHeader.Value != "order:1" {
		t.Fatalf("aggregate id header = %+v, want order:1", idHeader)
	}
	versionHeader, ok := msg.Headers.Get(AggregateVersionHeader)
	if !ok || versionHeader.Value != "1" {
		t.Fatalf("aggregate version header = %+v, want 1", versionHeader)
	}
	if !msg.Timestamp.Equal(events[0].OccurredOn()) {
		t.Fatalf("timestamp = %v, want %v", msg.Timestamp, events[0].OccurredOn())
	}
}

func TestMessagingEventStreamDispatcherSerializeError(t *testing.T) {
	d := NewMessagingEventStreamDispatcher[testAggregateID, testEvent](stubCollectionSerializer{err: errors.New("boom")}, &stubPublisher{})

	dispatched := eventbus.DispatchedEventStreamVersion[testAggregateID, testEvent]{
		EventStreamVersion: golphin.EventStreamVersion[testAggregateID, testEvent]{
			AggregateID: testAggregateID("1"),
			Version:     golphin.StartVersion,
			Events:      []testEvent{newTestEvent()},
		},
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "1"},
	}
	if err := d.Dispatch(context.Background(), dispatched); err == nil {
		t.Fatal("expected serialize error to propagate")
	}
}

func TestMessagingEventStreamHandlerHandle(t *testing.T) {
	aggregateRegistry, err := golphin.NewAggregateRegistry(
		golphin.Register("order", func(string) testAggregateID { return testAggregateID("") }),
	)
	if err != nil {
		t.Fatalf("aggregate registry: %v", err)
	}

	converters := newEventStreamConverters(t)
	registry := &stubStreamHandlerRegistry{}
	handler := NewMessagingEventStreamHandler[testAggregateID, testEvent](registry, aggregateRegistry, avro.NewCollectionDeserializerProvider(avro.BinaryEncoder{}, converters))

	occurredAt := time.Now()
	msg := serializeEventStream(t, converters, []testEvent{newTestEvent()}, versionHeader(), occurredAt)

	if err := handler.Handle(context.Background(), msg); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if len(registry.handled) != 1 {
		t.Fatalf("handled = %d, want 1", len(registry.handled))
	}
	h := registry.handled[0]
	if h.Dispatched.EventStreamVersion.Version != golphin.StartVersion {
		t.Fatalf("version = %d, want 1", h.Dispatched.EventStreamVersion.Version)
	}
	if got := h.Dispatched.AggregateKey; got != (golphin.AggregateKey{AggregateType: "order", AggregateID: "1"}) {
		t.Fatalf("aggregate key = %+v, want order:1", got)
	}
}

func TestMessagingEventStreamHandlerMissingVersionHeader(t *testing.T) {
	aggregateRegistry, _ := golphin.NewAggregateRegistry(
		golphin.Register("order", func(string) testAggregateID { return testAggregateID("") }),
	)
	converters := newEventStreamConverters(t)
	handler := NewMessagingEventStreamHandler[testAggregateID, testEvent](
		&stubStreamHandlerRegistry{},
		aggregateRegistry,
		avro.NewCollectionDeserializerProvider(avro.BinaryEncoder{}, converters),
	)

	msg := serializeEventStream(t, converters, []testEvent{newTestEvent()}, messaging.NewMessageHeaders(), time.Now())

	if err := handler.Handle(context.Background(), msg); err == nil {
		t.Fatal("expected missing version header error")
	}
}

func TestMessagingEventStreamHandlerEmptyStream(t *testing.T) {
	aggregateRegistry, _ := golphin.NewAggregateRegistry(
		golphin.Register("order", func(string) testAggregateID { return testAggregateID("") }),
	)
	converters := newEventStreamConverters(t)
	handler := NewMessagingEventStreamHandler[testAggregateID, testEvent](
		&stubStreamHandlerRegistry{},
		aggregateRegistry,
		avro.NewCollectionDeserializerProvider(avro.BinaryEncoder{}, converters),
	)

	msg := serializeEventStream(t, converters, []testEvent{}, versionHeader(), time.Now())

	if err := handler.Handle(context.Background(), msg); err == nil {
		t.Fatal("expected empty stream error")
	}
}

// Compile-time interface compliance.
var (
	_ eventbus.EventStreamDispatcher[golphin.AggregateID, golphin.Event] = (*MessagingEventStreamDispatcher[golphin.AggregateID, golphin.Event])(nil)
	_ messaging.MessageConsumerHandler                                   = (*MessagingEventStreamHandler[testAggregateID, testEvent])(nil)
)
