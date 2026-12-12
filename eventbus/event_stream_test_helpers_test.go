package eventbus

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

func newTestEventStreamVersion() golphin.EventStreamVersion[testAggregateID, testEvent] {
	return golphin.EventStreamVersion[testAggregateID, testEvent]{
		AggregateID: testAggregateID("1"),
		Version:     golphin.StartVersion,
		Events:      []testEvent{newTestEvent(testAggregateID("1"))},
	}
}

type stubStreamDispatcher[ID golphin.AggregateID, E golphin.Event] struct {
	dispatched []DispatchedEventStreamVersion[ID, E]
	err        error
}

func (d *stubStreamDispatcher[ID, E]) Dispatch(_ context.Context, esv DispatchedEventStreamVersion[ID, E]) error {
	d.dispatched = append(d.dispatched, esv)
	return d.err
}

type stubStreamHandler[ID golphin.AggregateID, E golphin.Event] struct {
	handled []golphin.EventStreamVersion[ID, E]
	err     error
}

func (h *stubStreamHandler[ID, E]) Handle(_ context.Context, esv golphin.EventStreamVersion[ID, E]) error {
	h.handled = append(h.handled, esv)
	return h.err
}
