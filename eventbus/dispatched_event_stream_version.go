package eventbus

import (
	"time"

	"github.com/gustavogitzel/golphin"
)

// DispatchedEventStreamVersion wraps an EventStreamVersion with its aggregate
// key and dispatch time.
type DispatchedEventStreamVersion[ID golphin.AggregateID, E golphin.Event] struct {
	EventStreamVersion golphin.EventStreamVersion[ID, E]
	DispatchedOn       time.Time
	AggregateKey       golphin.AggregateKey
}

// HandledEventStreamVersion wraps a DispatchedEventStreamVersion with the
// handling time.
type HandledEventStreamVersion[ID golphin.AggregateID, E golphin.Event] struct {
	Dispatched DispatchedEventStreamVersion[ID, E]
	HandledOn  time.Time
}

// Handled wraps the dispatched event stream version with the current handling
// time.
func (d DispatchedEventStreamVersion[ID, E]) Handled() HandledEventStreamVersion[ID, E] {
	return HandledEventStreamVersion[ID, E]{Dispatched: d, HandledOn: time.Now()}
}
