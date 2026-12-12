package tracing

import (
	"context"
	"testing"

	"github.com/gustavogitzel/golphin"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestStartSpan(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	ctx, span := StartSpan(context.Background(), "command.dispatch",
		attribute.String("command_type", "pay_order"),
	)
	span.End()

	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	if got := ended[0].Name(); got != "command.dispatch" {
		t.Fatalf("span name = %q, want command.dispatch", got)
	}

	attrs := ended[0].Attributes()
	if len(attrs) != 1 || string(attrs[0].Key) != "command_type" || attrs[0].Value.AsString() != "pay_order" {
		t.Fatalf("span attributes = %v, want command_type=pay_order", attrs)
	}

	// The returned ctx carries the span as active, so downstream spans nest.
	if got := trace.SpanFromContext(ctx); !got.SpanContext().IsValid() {
		t.Fatal("returned ctx must carry an active span")
	}
}

func TestCorrelationIDAttribute(t *testing.T) {
	if got := CorrelationIDAttribute(context.Background()).Value.AsString(); got != "" {
		t.Fatalf("empty ctx correlation attribute = %q, want empty", got)
	}

	ctx := golphin.WithCorrelationID(context.Background(), "corr-1")
	if got := CorrelationIDAttribute(ctx).Value.AsString(); got != "corr-1" {
		t.Fatalf("correlation attribute = %q, want corr-1", got)
	}
}

func TestTraceIDsFromContext(t *testing.T) {
	if _, _, ok := TraceIDsFromContext(context.Background()); ok {
		t.Fatal("empty ctx must not carry a valid span")
	}

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	ctx, span := StartSpan(context.Background(), "command.dispatch")
	defer span.End()

	traceID, spanID, ok := TraceIDsFromContext(ctx)
	if !ok {
		t.Fatal("active span ctx must report valid trace/span ids")
	}
	if traceID == "" || traceID == "00000000000000000000000000000000" {
		t.Fatalf("trace id = %q, want non-zero", traceID)
	}
	if spanID == "" || spanID == "0000000000000000" {
		t.Fatalf("span id = %q, want non-zero", spanID)
	}
}
