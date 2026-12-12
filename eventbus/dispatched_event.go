// Package eventbus provides pub/sub dispatch of domain events to one or more
// handlers.
package eventbus

import (
	"time"

	"github.com/gustavogitzel/golphin"
)

// DispatchedEvent wraps an event with its aggregate key and dispatch time.
type DispatchedEvent struct {
	Event        golphin.Event
	DispatchedOn time.Time
	AggregateKey golphin.AggregateKey
}

// HandledEvent wraps a DispatchedEvent with the handling time.
type HandledEvent struct {
	Dispatched DispatchedEvent
	HandledOn  time.Time
}

// Handled wraps the dispatched event with the current handling time.
func (d DispatchedEvent) Handled() HandledEvent {
	return HandledEvent{Dispatched: d, HandledOn: time.Now()}
}
