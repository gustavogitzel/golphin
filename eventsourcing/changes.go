package eventsourcing

import "github.com/gustavogitzel/golphin"

// Changes is the pending-changes bookkeeping embedded in event-sourced aggregate
// roots. It holds uncollected events in an unexported field, so it is never
// serialized — the root remains a pure, serializable value (root == snapshot).
// It mirrors Koffee's `EventSourcedAggregateRoot.changes`.
type Changes[ID golphin.AggregateID, E golphin.Event] struct {
	events []E
}

// HasChanges reports whether there are pending (uncollected) changes.
func (c Changes[ID, E]) HasChanges() bool { return len(c.events) > 0 }

// Record appends a pending change and returns the updated Changes. The framework
// calls it from ApplyChange after Mutate.
func (c Changes[ID, E]) Record(event E) Changes[ID, E] {
	c.events = append(c.events, event)
	return c
}

// DrainChanges removes and returns the pending events together with a Changes
// that has no pending events.
func (c Changes[ID, E]) DrainChanges() ([]E, Changes[ID, E]) {
	e := c.events
	c.events = nil
	return e, c
}
