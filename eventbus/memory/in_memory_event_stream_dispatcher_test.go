package memory

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
)

type stubStreamHandlerRegistry[ID golphin.AggregateID, E golphin.Event] struct {
	handled []eventbus.HandledEventStreamVersion[ID, E]
	err     error
}

func (r *stubStreamHandlerRegistry[ID, E]) Handle(_ context.Context, esv eventbus.HandledEventStreamVersion[ID, E]) error {
	r.handled = append(r.handled, esv)
	return r.err
}

func newTestEventStreamVersion() golphin.EventStreamVersion[testAggregateID, testEvent] {
	return golphin.EventStreamVersion[testAggregateID, testEvent]{
		AggregateID: testAggregateID("1"),
		Version:     golphin.StartVersion,
		Events:      []testEvent{newTestEvent()},
	}
}

func dispatchedEventStreamVersion() eventbus.DispatchedEventStreamVersion[testAggregateID, testEvent] {
	return eventbus.DispatchedEventStreamVersion[testAggregateID, testEvent]{
		EventStreamVersion: newTestEventStreamVersion(),
		DispatchedOn:       time.Now(),
		AggregateKey:       golphin.AggregateKey{AggregateType: "order", AggregateID: "1"},
	}
}

func TestInMemoryEventStreamDispatch(t *testing.T) {
	registry := &stubStreamHandlerRegistry[testAggregateID, testEvent]{}
	dispatcher := NewInMemoryEventStreamDispatcher(registry)

	if err := dispatcher.Dispatch(context.Background(), dispatchedEventStreamVersion()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(registry.handled) != 1 {
		t.Fatalf("handler called %d times, want 1", len(registry.handled))
	}
	if registry.handled[0].HandledOn.IsZero() {
		t.Fatal("HandledOn must be set")
	}
	if got := reflect.TypeOf(registry.handled[0].Dispatched.EventStreamVersion.Events[0]).String(); got != reflect.TypeOf(testEvent{}).String() {
		t.Fatalf("handled event type = %q, want %q", got, reflect.TypeOf(testEvent{}).String())
	}
}

func TestInMemoryEventStreamDispatchPropagatesError(t *testing.T) {
	registry := &stubStreamHandlerRegistry[testAggregateID, testEvent]{err: errors.New("boom")}
	dispatcher := NewInMemoryEventStreamDispatcher(registry)

	err := dispatcher.Dispatch(context.Background(), dispatchedEventStreamVersion())
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected handler error to propagate, got %v", err)
	}
}
