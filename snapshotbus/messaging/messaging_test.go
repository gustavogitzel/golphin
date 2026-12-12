package messaging

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/messaging"
	msgs "github.com/gustavogitzel/golphin/messaging/serialization"
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/avro"
	"github.com/gustavogitzel/golphin/snapshotbus"
)

type testAggregateID string

func (id testAggregateID) String() string { return string(id) }

type testRoot struct{ id string }

func (r testRoot) ID() testAggregateID { return testAggregateID(r.id) }

// wireRoot is the Avro representation of testRoot (its field is unexported, so
// the converter projects to/from this tagged DTO).
type wireRoot struct {
	ID string `avro:"id"`
}

const testRootSchema = `{"type":"record","name":"TestRoot","fields":[{"name":"id","type":"string"}]}`

func newSnapshotConverters(t *testing.T) *avro.ConverterRegistry {
	t.Helper()
	reg, err := avro.NewSchemaVersionRegistry(
		"1",
		serialization.FullTransitive,
		map[serialization.SchemaVersion]string{"1": testRootSchema},
	)
	if err != nil {
		t.Fatalf("schema registry: %v", err)
	}
	conv := avro.NewConverter[testRoot, wireRoot](
		func(r testRoot) wireRoot { return wireRoot{ID: r.id} },
		func(w wireRoot) testRoot { return testRoot{id: w.ID} },
		reg,
	)
	registry := avro.NewConverterRegistry()
	if err := registry.Register(conv); err != nil {
		t.Fatalf("register: %v", err)
	}
	return registry
}

func serializeSnapshot(t *testing.T, converters *avro.ConverterRegistry, root testRoot, ref messaging.MessageReference, headers messaging.MessageHeaders, ts time.Time) messaging.Message {
	t.Helper()
	data, err := avro.NewSerializerProvider(avro.BinaryEncoder{}, converters).Serialize(context.Background(), root)
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	return msgs.SerializedMessage(ref, data, headers, ts)
}

func versionHeader() messaging.MessageHeaders {
	return messaging.NewMessageHeaders(messaging.MessageHeader{Name: AggregateVersionHeader, Value: "5"})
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
	handled []snapshotbus.HandledSnapshot[testAggregateID, testRoot]
	err     error
}

func (r *stubHandlerRegistry) Handle(_ context.Context, s snapshotbus.HandledSnapshot[testAggregateID, testRoot]) error {
	r.handled = append(r.handled, s)
	return r.err
}

func newTestAggregateRegistry() *golphin.AggregateRegistry {
	registry, _ := golphin.NewAggregateRegistry(
		golphin.Register("order", func(s string) testAggregateID { return testAggregateID(s) }),
	)
	return registry
}

func TestMessagingSnapshotDispatcherDispatch(t *testing.T) {
	serializer := stubSerializer{data: serialization.SerializedData{Data: []byte("p"), Encoding: serialization.BINARY, Provider: serialization.AVRO}}
	publisher := &stubPublisher{}
	d := NewMessagingSnapshotDispatcher[testAggregateID, testRoot](serializer, publisher)

	takenOn := time.Now()
	dispatched := snapshotbus.DispatchedSnapshot[testAggregateID, testRoot]{
		Snapshot: golphin.AggregateSnapshot[testAggregateID, testRoot]{
			Root:    testRoot{id: "o1"},
			Version: 5,
			TakenOn: takenOn,
		},
		DispatchedOn: time.Now(),
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "o1"},
	}

	if err := d.Dispatch(context.Background(), dispatched); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(publisher.published) != 1 {
		t.Fatalf("published = %d, want 1", len(publisher.published))
	}
	msg := publisher.published[0]
	if msg.Ref.Key() != messaging.MessageKey("order:o1") {
		t.Fatalf("key = %q, want order:o1", msg.Ref.Key())
	}
	if msg.Ref.ID() != messaging.MessageID("order:o1:5") {
		t.Fatalf("id = %q, want order:o1:5", msg.Ref.ID())
	}
	if string(msg.Payload) != "p" {
		t.Fatalf("payload = %q, want p", msg.Payload)
	}
	if h, ok := msg.Headers.Get(AggregateVersionHeader); !ok || h.Value != "5" {
		t.Fatalf("version header = %+v, want 5", h)
	}
	if h, ok := msg.Headers.Get(TakenOnHeader); !ok || h.Value != formatMillis(takenOn) {
		t.Fatalf("takenOn header = %+v, want %s", h, formatMillis(takenOn))
	}
}

func TestMessagingSnapshotDispatcherSerializeError(t *testing.T) {
	d := NewMessagingSnapshotDispatcher[testAggregateID, testRoot](stubSerializer{err: errors.New("boom")}, &stubPublisher{})

	dispatched := snapshotbus.DispatchedSnapshot[testAggregateID, testRoot]{
		Snapshot:     golphin.AggregateSnapshot[testAggregateID, testRoot]{Root: testRoot{id: "o1"}, Version: 5},
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "o1"},
	}
	if err := d.Dispatch(context.Background(), dispatched); err == nil {
		t.Fatal("expected serialize error to propagate")
	}
}

func TestMessagingSnapshotHandlerHandle(t *testing.T) {
	converters := newSnapshotConverters(t)
	registry := &stubHandlerRegistry{}
	handler := NewMessagingSnapshotHandler[testAggregateID, testRoot](registry, newTestAggregateRegistry(), avro.NewDeserializerProvider(avro.BinaryEncoder{}, converters))

	occurredAt := time.Now()
	msg := serializeSnapshot(t, converters, testRoot{id: "o1"}, messaging.NewSimpleMessageReference("order:o1:5", "order:o1"), versionHeader(), occurredAt)

	if err := handler.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(registry.handled) != 1 {
		t.Fatalf("handled = %d, want 1", len(registry.handled))
	}
	handled := registry.handled[0]
	if got := handled.Dispatched.AggregateKey; got != (golphin.AggregateKey{AggregateType: "order", AggregateID: "o1"}) {
		t.Fatalf("aggregate key = %+v, want order:o1", got)
	}
	if handled.Dispatched.Snapshot.Version != 5 {
		t.Fatalf("version = %d, want 5", handled.Dispatched.Snapshot.Version)
	}
	if !handled.Dispatched.DispatchedOn.Equal(occurredAt) {
		t.Fatalf("dispatched on = %v, want %v", handled.Dispatched.DispatchedOn, occurredAt)
	}
}

func TestMessagingSnapshotHandlerMissingVersion(t *testing.T) {
	handler := NewMessagingSnapshotHandler[testAggregateID, testRoot](
		&stubHandlerRegistry{},
		newTestAggregateRegistry(),
		avro.NewDeserializerProvider(avro.BinaryEncoder{}, newSnapshotConverters(t)),
	)

	msg := messaging.Message{
		Headers: messaging.NewMessageHeaders(
			messaging.MessageHeader{Name: "X-Golphin-Schema-Encoding", Value: "binary"},
			messaging.MessageHeader{Name: "X-Golphin-Schema-Provider", Value: "avro"},
		),
	}
	if err := handler.Handle(context.Background(), msg); err == nil {
		t.Fatal("expected missing version header error")
	}
}

func TestMessagingSnapshotHandlerExternalKey(t *testing.T) {
	converters := newSnapshotConverters(t)
	registry := &stubHandlerRegistry{}
	// Empty registry (no "order" registered) → external key.
	handler := NewMessagingSnapshotHandler[testAggregateID, testRoot](registry, golphin.EmptyAggregateRegistry(), avro.NewDeserializerProvider(avro.BinaryEncoder{}, converters))

	headers := messaging.NewMessageHeaders(
		messaging.MessageHeader{Name: AggregateVersionHeader, Value: "5"},
		messaging.MessageHeader{Name: AggregateIDHeader, Value: "order:o1"},
	)
	msg := serializeSnapshot(t, converters, testRoot{id: "o1"}, messaging.NewSimpleMessageReference("order:o1:5", "order:o1"), headers, time.Now())

	if err := handler.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(registry.handled) != 1 {
		t.Fatalf("handled = %d, want 1", len(registry.handled))
	}
	got := registry.handled[0].Dispatched.AggregateKey
	if got.AggregateType != "external_order" || got.AggregateID != "o1" {
		t.Fatalf("aggregate key = %+v, want external_order:o1", got)
	}
}

func TestMessagingSnapshotHandlerDeserializeError(t *testing.T) {
	// Empty registry: the snapshot root type has no converter, so deserialization
	// fails.
	handler := NewMessagingSnapshotHandler[testAggregateID, testRoot](
		&stubHandlerRegistry{},
		newTestAggregateRegistry(),
		avro.NewDeserializerProvider(avro.BinaryEncoder{}, avro.NewConverterRegistry()),
	)

	data := serialization.SerializedData{
		Data:     []byte{},
		Encoding: serialization.BINARY,
		Provider: serialization.AVRO,
	}
	msg := msgs.SerializedMessage(
		messaging.NewSimpleMessageReference("order:o1:5", "order:o1"),
		data,
		versionHeader(),
		time.Now(),
	)
	if err := handler.Handle(context.Background(), msg); err == nil {
		t.Fatal("expected deserialize error")
	}
}

func TestMessagingSnapshotHandlerInvalidVersion(t *testing.T) {
	handler := NewMessagingSnapshotHandler[testAggregateID, testRoot](
		&stubHandlerRegistry{},
		newTestAggregateRegistry(),
		avro.NewDeserializerProvider(avro.BinaryEncoder{}, newSnapshotConverters(t)),
	)

	msg := messaging.Message{
		Headers: messaging.NewMessageHeaders(
			messaging.MessageHeader{Name: "X-Golphin-Schema-Encoding", Value: "binary"},
			messaging.MessageHeader{Name: "X-Golphin-Schema-Provider", Value: "avro"},
			messaging.MessageHeader{Name: AggregateVersionHeader, Value: "not-a-number"},
		),
	}
	if err := handler.Handle(context.Background(), msg); err == nil {
		t.Fatal("expected invalid version header error")
	}
}

func TestMessagingSnapshotHandlerTakenOnHeader(t *testing.T) {
	converters := newSnapshotConverters(t)
	registry := &stubHandlerRegistry{}
	handler := NewMessagingSnapshotHandler[testAggregateID, testRoot](
		registry,
		newTestAggregateRegistry(),
		avro.NewDeserializerProvider(avro.BinaryEncoder{}, converters),
	)

	takenOn := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	headers := messaging.NewMessageHeaders(
		messaging.MessageHeader{Name: AggregateVersionHeader, Value: "5"},
		messaging.MessageHeader{Name: TakenOnHeader, Value: strconv.FormatInt(takenOn.UnixMilli(), 10)},
	)
	msg := serializeSnapshot(t, converters, testRoot{id: "o1"}, messaging.NewSimpleMessageReference("order:o1:5", "order:o1"), headers, time.Now())

	if err := handler.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if got := registry.handled[0].Dispatched.Snapshot.TakenOn; !got.Equal(takenOn) {
		t.Fatalf("takenOn = %v, want %v", got, takenOn)
	}
}

func TestMessagingSnapshotHandlerExternalFromRef(t *testing.T) {
	converters := newSnapshotConverters(t)
	registry := &stubHandlerRegistry{}
	handler := NewMessagingSnapshotHandler[testAggregateID, testRoot](
		registry,
		golphin.EmptyAggregateRegistry(),
		avro.NewDeserializerProvider(avro.BinaryEncoder{}, converters),
	)

	// No aggregate-id header; the key comes from the message reference key.
	msg := serializeSnapshot(t, converters, testRoot{id: "o1"}, messaging.NewSimpleMessageReference("order:o1:5", "order:o1"), versionHeader(), time.Now())

	if err := handler.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	got := registry.handled[0].Dispatched.AggregateKey
	if got.AggregateType != "external_order" || got.AggregateID != "o1" {
		t.Fatalf("aggregate key = %+v, want external_order:o1", got)
	}
}

func TestMessagingSnapshotHandlerExternalFallback(t *testing.T) {
	converters := newSnapshotConverters(t)
	registry := &stubHandlerRegistry{}
	handler := NewMessagingSnapshotHandler[testAggregateID, testRoot](
		registry,
		golphin.EmptyAggregateRegistry(),
		avro.NewDeserializerProvider(avro.BinaryEncoder{}, converters),
	)

	// Unparseable ref key → aggregate type is plain "external".
	msg := serializeSnapshot(t, converters, testRoot{id: "o1"}, messaging.NewSimpleMessageReference("id", "not-a-key"), versionHeader(), time.Now())

	if err := handler.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	got := registry.handled[0].Dispatched.AggregateKey
	if got.AggregateType != "external" || got.AggregateID != "o1" {
		t.Fatalf("aggregate key = %+v, want external:o1", got)
	}
}

func formatMillis(t time.Time) string {
	return strconv.FormatInt(t.UnixMilli(), 10)
}

// Compile-time interface compliance.
var (
	_ snapshotbus.SnapshotDispatcher[testAggregateID, testRoot] = (*MessagingSnapshotDispatcher[testAggregateID, testRoot])(nil)
	_ messaging.MessageConsumerHandler                          = (*MessagingSnapshotHandler[testAggregateID, testRoot])(nil)
)
