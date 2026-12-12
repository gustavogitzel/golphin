package tracing

import (
	"context"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type testAggregateID string

func (id testAggregateID) String() string { return string(id) }

type testEvent struct {
	eventID  golphin.EventID
	metadata map[string]string
}

func (e testEvent) AggregateID() golphin.AggregateID { return testAggregateID("agg-1") }
func (e testEvent) EventID() golphin.EventID         { return e.eventID }
func (e testEvent) OccurredOn() time.Time            { return time.Time{} }
func (e testEvent) Metadata() map[string]string      { return e.metadata }

func newTestProvider(t *testing.T) *tracetest.SpanRecorder {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	return recorder
}

func attrValue(attrs []attribute.KeyValue, key string) string {
	for _, a := range attrs {
		if string(a.Key) == key {
			return a.Value.AsString()
		}
	}
	return ""
}

func TestTracingDispatcherMiddleware(t *testing.T) {
	recorder := newTestProvider(t)

	called := false
	next := eventbus.DispatchFunc(func(ctx context.Context, event eventbus.DispatchedEvent) error {
		called = true
		return nil
	})
	wrapped := TracingDispatcherMiddleware()(next)

	event := testEvent{eventID: golphin.EventID("evt-1"), metadata: map[string]string{golphin.CorrelationIDKey: "corr-1"}}
	dispatched := eventbus.DispatchedEvent{
		Event:        event,
		DispatchedOn: time.Now(),
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "agg-1"},
	}

	if err := wrapped(context.Background(), dispatched); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if !called {
		t.Fatal("next was not called")
	}

	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	if got := ended[0].Name(); got != "event.dispatch" {
		t.Fatalf("span name = %q, want event.dispatch", got)
	}
	attrs := ended[0].Attributes()
	if got := attrValue(attrs, "event_id"); got != "evt-1" {
		t.Fatalf("event_id attribute = %q, want evt-1", got)
	}
	if got := attrValue(attrs, golphin.CorrelationIDKey); got != "corr-1" {
		t.Fatalf("correlation_id attribute = %q, want corr-1", got)
	}
}

func TestTracingHandlerMiddleware(t *testing.T) {
	recorder := newTestProvider(t)

	next := eventbus.HandleFunc(func(ctx context.Context, event eventbus.HandledEvent) error {
		return nil
	})
	wrapped := TracingHandlerMiddleware()(next)

	event := testEvent{eventID: golphin.EventID("evt-1")}
	handled := eventbus.HandledEvent{
		Dispatched: eventbus.DispatchedEvent{
			Event:        event,
			DispatchedOn: time.Now(),
			AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "agg-1"},
		},
		HandledOn: time.Now(),
	}

	if err := wrapped(context.Background(), handled); err != nil {
		t.Fatalf("handle: %v", err)
	}

	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	if got := ended[0].Name(); got != "event.handle" {
		t.Fatalf("span name = %q, want event.handle", got)
	}
}
