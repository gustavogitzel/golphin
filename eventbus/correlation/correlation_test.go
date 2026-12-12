package correlation

import (
	"context"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// mutableEvent implements golphin.MutableMetadataEvent for the tagging tests.
type mutableEvent struct {
	aggregateID golphin.AggregateID
	eventID     golphin.EventID
	occurredOn  time.Time
	metadata    map[string]string
}

func (e mutableEvent) AggregateID() golphin.AggregateID { return e.aggregateID }
func (e mutableEvent) EventID() golphin.EventID         { return e.eventID }
func (e mutableEvent) OccurredOn() time.Time            { return e.occurredOn }
func (e mutableEvent) Metadata() map[string]string      { return e.metadata }

func (e mutableEvent) AppendMetadata(key, value string) mutableEvent {
	out := make(map[string]string, len(e.metadata)+1)
	for k, v := range e.metadata {
		out[k] = v
	}
	out[key] = value
	e.metadata = out
	return e
}

var _ golphin.MutableMetadataEvent[mutableEvent] = mutableEvent{}

func TestHandlerMiddlewareSetsCausalCause(t *testing.T) {
	src := mutableEvent{
		eventID:  golphin.EventID("evt-src"),
		metadata: map[string]string{golphin.CorrelationIDKey: "corr-1", golphin.TriggerUserIDKey: "user-1"},
	}

	var capturedCtx context.Context
	next := func(ctx context.Context, _ eventbus.HandledEvent) error {
		capturedCtx = ctx
		return nil
	}

	handled := eventbus.DispatchedEvent{Event: src}.Handled()
	if err := HandlerMiddleware()(next)(context.Background(), handled); err != nil {
		t.Fatalf("handle: %v", err)
	}

	corr, cause, user, ok := golphin.CausalCauseFrom(capturedCtx)
	if !ok {
		t.Fatal("handler middleware must set the causal cause")
	}
	if corr != "corr-1" || cause != "evt-src" || user != "user-1" {
		t.Fatalf("causal cause = (%q, %q, %q), want (corr-1, evt-src, user-1)", corr, cause, user)
	}
}

func TestDispatchMiddlewareTagsCausalChain(t *testing.T) {
	ctx := golphin.WithCausalCause(context.Background(), "corr-1", "evt-src", "user-1")
	out := mutableEvent{eventID: golphin.EventID("evt-out"), metadata: map[string]string{}}

	dispatched := dispatch(t, ctx, out)

	m := dispatched.Event.Metadata()
	if m[golphin.CorrelationIDKey] != "corr-1" {
		t.Fatalf("correlation_id = %q, want corr-1", m[golphin.CorrelationIDKey])
	}
	if m[golphin.CausationIDKey] != "evt-src" {
		t.Fatalf("causation_id = %q, want evt-src", m[golphin.CausationIDKey])
	}
	if m[golphin.TriggerUserIDKey] != "user-1" {
		t.Fatalf("trigger_user_id = %q, want user-1", m[golphin.TriggerUserIDKey])
	}
}

func TestDispatchMiddlewareKeepsExistingMetadata(t *testing.T) {
	ctx := golphin.WithCausalCause(context.Background(), "corr-1", "evt-src", "user-1")
	out := mutableEvent{
		eventID:  golphin.EventID("evt-out"),
		metadata: map[string]string{golphin.CorrelationIDKey: "corr-original"},
	}

	dispatched := dispatch(t, ctx, out)

	m := dispatched.Event.Metadata()
	if m[golphin.CorrelationIDKey] != "corr-original" {
		t.Fatalf("correlation_id = %q, want corr-original (not overwritten)", m[golphin.CorrelationIDKey])
	}
	if m[golphin.CausationIDKey] != "evt-src" {
		t.Fatalf("causation_id = %q, want evt-src", m[golphin.CausationIDKey])
	}
}

func TestDispatchMiddlewareTagsTraceSpan(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	ctx, span := tracing.StartSpan(context.Background(), "handler")
	defer span.End()

	out := mutableEvent{eventID: golphin.EventID("evt-out"), metadata: map[string]string{}}
	dispatched := dispatch(t, ctx, out)

	m := dispatched.Event.Metadata()
	if m[golphin.TraceIDKey] == "" {
		t.Fatal("trace_id must be tagged")
	}
	if m[golphin.SpanIDKey] == "" {
		t.Fatal("span_id must be tagged")
	}
}

func dispatch(t *testing.T, ctx context.Context, out mutableEvent) eventbus.DispatchedEvent {
	t.Helper()
	var dispatched eventbus.DispatchedEvent
	next := func(_ context.Context, e eventbus.DispatchedEvent) error {
		dispatched = e
		return nil
	}
	if err := DispatchMiddleware()(next)(ctx, eventbus.DispatchedEvent{Event: out}); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	return dispatched
}
