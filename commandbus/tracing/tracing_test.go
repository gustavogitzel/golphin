package tracing

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type testAggregateID string

func (id testAggregateID) String() string { return string(id) }

type testCommand struct {
	aggregateID golphin.AggregateID
	commandID   commandbus.CommandID
	createdOn   time.Time
	metadata    map[string]string
}

func (c testCommand) AggregateID() golphin.AggregateID { return c.aggregateID }
func (c testCommand) CommandID() commandbus.CommandID  { return c.commandID }
func (c testCommand) CreatedOn() time.Time             { return c.createdOn }
func (c testCommand) Metadata() map[string]string      { return c.metadata }

func newTestCommand() testCommand {
	return testCommand{
		aggregateID: testAggregateID("agg-1"),
		commandID:   commandbus.NewCommandID(),
		createdOn:   time.Now(),
		metadata:    map[string]string{},
	}
}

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
	next := commandbus.DispatchFunc(func(ctx context.Context, command commandbus.DispatchedCommand) (any, error) {
		called = true
		return "ok", nil
	})
	wrapped := TracingDispatcherMiddleware()(next)

	cmd := newTestCommand()
	dispatched := commandbus.DispatchedCommand{
		Command:           cmd,
		DispatchedOn:      time.Now(),
		AggregateMetadata: golphin.AggregateMetadata{Name: "order"},
	}

	if _, err := wrapped(context.Background(), dispatched); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if !called {
		t.Fatal("next was not called")
	}

	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	if got := ended[0].Name(); got != "command.dispatch" {
		t.Fatalf("span name = %q, want command.dispatch", got)
	}
	attrs := ended[0].Attributes()
	if got := attrValue(attrs, "aggregate"); got != "order" {
		t.Fatalf("aggregate attribute = %q, want order", got)
	}
	if got := attrValue(attrs, "aggregate_id"); got != "agg-1" {
		t.Fatalf("aggregate_id attribute = %q, want agg-1", got)
	}
	if got := attrValue(attrs, "command_type"); got != "tracing.testCommand" {
		t.Fatalf("command_type attribute = %q, want tracing.testCommand", got)
	}
}

func TestTracingDispatcherMiddlewareRecordsError(t *testing.T) {
	recorder := newTestProvider(t)

	next := commandbus.DispatchFunc(func(ctx context.Context, command commandbus.DispatchedCommand) (any, error) {
		return nil, errors.New("boom")
	})
	wrapped := TracingDispatcherMiddleware()(next)

	cmd := newTestCommand()
	dispatched := commandbus.DispatchedCommand{
		Command:           cmd,
		DispatchedOn:      time.Now(),
		AggregateMetadata: golphin.AggregateMetadata{Name: "order"},
	}

	if _, err := wrapped(context.Background(), dispatched); err == nil {
		t.Fatal("expected error to propagate")
	}

	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	if got := ended[0].Status().Code.String(); got != "Error" {
		t.Fatalf("span status = %q, want Error", got)
	}
}

func TestTracingHandlerMiddleware(t *testing.T) {
	recorder := newTestProvider(t)

	called := false
	next := commandbus.HandleFunc(func(ctx context.Context, command commandbus.HandledCommand) (any, error) {
		called = true
		return nil, nil
	})
	wrapped := TracingHandlerMiddleware()(next)

	cmd := newTestCommand()
	handled := commandbus.HandledCommand{
		Dispatched: commandbus.DispatchedCommand{
			Command:           cmd,
			DispatchedOn:      time.Now(),
			AggregateMetadata: golphin.AggregateMetadata{Name: "order"},
		},
		HandledOn: time.Now(),
	}

	if _, err := wrapped(context.Background(), handled); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if !called {
		t.Fatal("next was not called")
	}

	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	if got := ended[0].Name(); got != "command.handle" {
		t.Fatalf("span name = %q, want command.handle", got)
	}
}
