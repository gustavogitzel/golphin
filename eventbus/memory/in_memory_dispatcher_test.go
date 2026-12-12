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

type testAggregateID string

func (id testAggregateID) String() string { return string(id) }

type testEvent struct {
	aggregateID golphin.AggregateID
	eventID     golphin.EventID
	occurredOn  time.Time
	metadata    map[string]string
}

func (e testEvent) AggregateID() golphin.AggregateID { return e.aggregateID }
func (e testEvent) EventID() golphin.EventID         { return e.eventID }
func (e testEvent) OccurredOn() time.Time            { return e.occurredOn }
func (e testEvent) Metadata() map[string]string      { return e.metadata }

// testEvent2 is a second event type for multi-type handler registration tests.
type testEvent2 struct {
	testEvent
}

func newTestEvent() testEvent {
	return testEvent{
		aggregateID: testAggregateID("1"),
		eventID:     golphin.NewEventID(),
		occurredOn:  time.Now(),
		metadata:    map[string]string{},
	}
}

func dispatchedEvent() eventbus.DispatchedEvent {
	return eventbus.DispatchedEvent{
		Event:        newTestEvent(),
		DispatchedOn: time.Now(),
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "1"},
	}
}

type stubHandlerRegistry struct {
	handled []eventbus.HandledEvent
	err     error
}

func (r *stubHandlerRegistry) Handle(_ context.Context, event eventbus.HandledEvent) error {
	r.handled = append(r.handled, event)
	return r.err
}

func TestInMemoryDispatch(t *testing.T) {
	registry := &stubHandlerRegistry{}
	dispatcher := NewInMemoryEventDispatcher(registry)

	dispatched := dispatchedEvent()
	if err := dispatcher.Dispatch(context.Background(), dispatched); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(registry.handled) != 1 {
		t.Fatalf("handler called %d times, want 1", len(registry.handled))
	}
	if got := reflect.TypeOf(registry.handled[0].Dispatched.Event).String(); got != reflect.TypeOf(testEvent{}).String() {
		t.Fatalf("handled event type = %q, want %q", got, reflect.TypeOf(testEvent{}).String())
	}
	if registry.handled[0].HandledOn.IsZero() {
		t.Fatal("HandledOn must be set")
	}
}

func TestInMemoryDispatchPropagatesError(t *testing.T) {
	registry := &stubHandlerRegistry{err: errors.New("boom")}
	dispatcher := NewInMemoryEventDispatcher(registry)

	err := dispatcher.Dispatch(context.Background(), dispatchedEvent())
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected handler error to propagate, got %v", err)
	}
}
