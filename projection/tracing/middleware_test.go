package tracing

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/projection"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func newTestProvider(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	return recorder
}

func TestTracingProjectionMiddleware(t *testing.T) {
	recorder := newTestProvider(t)

	next := projection.ExecuteFunc(func(context.Context) (int, error) { return 7, nil })
	wrapped := TracingProjectionMiddleware()("order-summary")(next)

	if _, err := wrapped(context.Background()); err != nil {
		t.Fatal(err)
	}

	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	if got := ended[0].Name(); got != "projection.batch" {
		t.Fatalf("span name = %q, want projection.batch", got)
	}
}

func TestTracingProjectionMiddlewareRecordsError(t *testing.T) {
	recorder := newTestProvider(t)

	wantErr := errors.New("apply failed")
	next := projection.ExecuteFunc(func(context.Context) (int, error) { return 0, wantErr })
	wrapped := TracingProjectionMiddleware()("order-summary")(next)

	if _, err := wrapped(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}

	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	if got := ended[0].Status().Code.String(); got == "" {
		t.Fatal("span must record an error status")
	}
}
