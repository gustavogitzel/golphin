package tracing

import (
	"context"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type testAggregateID string

func (id testAggregateID) String() string { return string(id) }

func newTestProvider(t *testing.T) *tracetest.SpanRecorder {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	return recorder
}

func TestTraceAppend(t *testing.T) {
	recorder := newTestProvider(t)

	called := false
	next := eventstore.AppendFunc(func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID, raw eventstore.RawEventStreamVersion) error {
		called = true
		return nil
	})
	wrapped := TracingMiddleware().AppendToStream(next)

	raw := eventstore.RawEventStreamVersion{
		StreamID:    golphin.AggregateKey{AggregateType: "order", AggregateID: "agg-1"},
		Version:     golphin.StartVersion,
		TotalEvents: 2,
	}
	if err := wrapped(context.Background(), eventstore.EventStoreID("store-1"), testAggregateID("agg-1"), raw); err != nil {
		t.Fatalf("append: %v", err)
	}
	if !called {
		t.Fatal("next was not called")
	}

	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	if got := ended[0].Name(); got != "eventstore.append" {
		t.Fatalf("span name = %q, want eventstore.append", got)
	}
}

func TestTraceLoad(t *testing.T) {
	recorder := newTestProvider(t)

	next := eventstore.LoadFunc(func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID) ([]eventstore.RawEventStreamVersion, error) {
		return nil, nil
	})
	wrapped := TracingMiddleware().LoadEventStream(next)

	if _, err := wrapped(context.Background(), eventstore.EventStoreID("store-1"), testAggregateID("agg-1")); err != nil {
		t.Fatalf("load: %v", err)
	}

	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	if got := ended[0].Name(); got != "eventstore.load" {
		t.Fatalf("span name = %q, want eventstore.load", got)
	}
}
