// Package tracing provides a thin OpenTelemetry facade for golphin: a shared
// tracer plus a span helper. The core stays vendor-agnostic — the actual
// exporter/propagator (Datadog, Jaeger, ...) is configured by the application at
// bootstrap, not here. When no provider is configured, OTel defaults to a noop
// tracer, so spans are safe to create with zero overhead.
package tracing

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// TracerName is the instrumentation name shared by every golphin span.
const TracerName = "github.com/gustavogitzel/golphin"

// Tracer returns the golphin tracer from the configured OTel TracerProvider.
func Tracer() trace.Tracer {
	return otel.Tracer(TracerName)
}

// StartSpan starts a span with the given name and attributes, returning the
// derived context (carrying the span as active) together with the span.
func StartSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return Tracer().Start(ctx, name, trace.WithAttributes(attrs...))
}

// CorrelationIDAttribute returns the correlation id extracted from ctx as a span
// attribute, so a trace can be joined back to its originating request. Empty
// string when absent.
func CorrelationIDAttribute(ctx context.Context) attribute.KeyValue {
	id, _ := golphin.CorrelationIDFrom(ctx)
	return attribute.String(golphin.CorrelationIDKey, id)
}

// TraceIDsFromContext returns the W3C trace and span IDs (hex) of the active
// span in ctx, and whether the span is valid (recording). Use it to tag
// messages with the technical trace path alongside correlation/causation.
// Returns ("", "", false) when there is no active/valid span (e.g. tracing
// disabled — OTel then exposes the noop span).
func TraceIDsFromContext(ctx context.Context) (traceID, spanID string, ok bool) {
	sc := trace.SpanFromContext(ctx).SpanContext()
	if !sc.IsValid() {
		return "", "", false
	}
	return sc.TraceID().String(), sc.SpanID().String(), true
}
