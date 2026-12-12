package eventbus

import (
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
)

func TestDispatchedEventHandled(t *testing.T) {
	d := DispatchedEvent{
		Event:        newTestEvent(testAggregateID("1")),
		DispatchedOn: time.Now(),
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "1"},
	}
	h := d.Handled()
	if h.HandledOn.IsZero() {
		t.Fatal("HandledOn must be set")
	}
	if h.Dispatched.AggregateKey != d.AggregateKey {
		t.Fatal("AggregateKey must be preserved")
	}
	if h.Dispatched.Event.EventID() != d.Event.EventID() {
		t.Fatal("Event must be preserved")
	}
	if h.Dispatched.DispatchedOn != d.DispatchedOn {
		t.Fatal("DispatchedOn must be preserved")
	}
}

func TestErrorMessages(t *testing.T) {
	dne := EventDispatcherNotFoundError{EventType: "order_created"}
	if got := dne.Error(); got != `event dispatcher not found for event type "order_created"` {
		t.Fatalf("dispatcher error = %q", got)
	}

	hne := EventHandlerNotFoundError{EventType: "order_created"}
	if got := hne.Error(); got != `event handler not found for event type "order_created"` {
		t.Fatalf("handler error = %q", got)
	}

	if got := ErrUnexpectedEvent.Error(); got != "unexpected event type" {
		t.Fatalf("unexpected error = %q", got)
	}
}
