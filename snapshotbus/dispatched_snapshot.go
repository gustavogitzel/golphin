package snapshotbus

import (
	"time"

	"github.com/gustavogitzel/golphin"
)

// DispatchedSnapshot wraps an AggregateSnapshot with its aggregate key and
// dispatch time.
type DispatchedSnapshot[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	Snapshot     golphin.AggregateSnapshot[ID, A]
	DispatchedOn time.Time
	AggregateKey golphin.AggregateKey
}

// HandledSnapshot wraps a DispatchedSnapshot with the handling time.
type HandledSnapshot[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	Dispatched DispatchedSnapshot[ID, A]
	HandledOn  time.Time
}

// Handled wraps the dispatched snapshot with the current handling time.
func (d DispatchedSnapshot[ID, A]) Handled() HandledSnapshot[ID, A] {
	return HandledSnapshot[ID, A]{Dispatched: d, HandledOn: time.Now()}
}
