package observability

import (
	"context"
	"testing"

	"gopkg.in/DataDog/dd-trace-go.v1/ddtrace/mocktracer"
	"gopkg.in/DataDog/dd-trace-go.v1/ddtrace/tracer"
)

func TestWithTraceInjectsDatadogIDs(t *testing.T) {
	mt := mocktracer.Start()
	defer mt.Stop()

	span, ctx := tracer.StartSpanFromContext(context.Background(), "test.operation")
	defer span.Finish()

	args := withTrace(ctx, []any{"key", "value"})

	// key, value, dd.trace_id, <traceID>, dd.span_id, <spanID>
	if len(args) != 6 {
		t.Fatalf("want 6 args, got %d: %v", len(args), args)
	}
	if args[0] != "key" || args[1] != "value" {
		t.Fatalf("original args not preserved: %v", args)
	}
	if args[2] != "dd.trace_id" || args[4] != "dd.span_id" {
		t.Fatalf("missing dd keys: %v", args)
	}
	if traceID, ok := args[3].(string); !ok || traceID == "" || traceID == "0" {
		t.Fatalf("invalid dd.trace_id: %v", args[3])
	}
	if spanID, ok := args[5].(string); !ok || spanID == "" || spanID == "0" {
		t.Fatalf("invalid dd.span_id: %v", args[5])
	}
}

func TestWithTraceNoSpan(t *testing.T) {
	args := withTrace(context.Background(), []any{"key", "value"})
	if len(args) != 2 {
		t.Fatalf("want 2 args (no injection), got %d: %v", len(args), args)
	}
}
