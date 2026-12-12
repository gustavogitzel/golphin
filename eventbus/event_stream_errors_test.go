package eventbus

import "testing"

func TestEventStreamErrorMessages(t *testing.T) {
	dne := EventStreamDispatcherNotFoundError{AggregateType: "order"}
	if got := dne.Error(); got != `event stream dispatcher not found for aggregate "order"` {
		t.Fatalf("dispatcher error = %q", got)
	}

	hne := EventStreamHandlerNotFoundError{EventType: "order_created"}
	if got := hne.Error(); got != `event stream handler not found for event type "order_created"` {
		t.Fatalf("handler error = %q", got)
	}
}
