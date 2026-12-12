// Package eventsourcing implements the event-sourced aggregate strategy on top
// of the golphin core: state is derived from events via a Mutate method supplied
// by the aggregate, while the replay/apply mechanics live in the framework.
// The aggregate root embeds Changes (which tracks pending changes) and is itself
// a serializable value — change tracking lives on the embedded Changes (not on
// the instance), and the domain applies changes via the framework's ApplyChange.
package eventsourcing

import "github.com/gustavogitzel/golphin"

// EventSourcedAggregate is the contract for an event-sourced aggregate root: it
// exposes identity (via golphin.AggregateRoot), derives its next state from an
// event via Mutate (which delegates to the domain event's own Mutate, keeping the
// aggregate open/closed), and carries its pending changes via the embedded
// Changes (Changes/WithChanges are the functional getter/setter the framework
// uses to record and drain changes).
type EventSourcedAggregate[ID golphin.AggregateID, E golphin.Event, A any] interface {
	golphin.AggregateRoot[ID]

	// Mutate derives the next root from an event WITHOUT recording it as a
	// pending change. The aggregate delegates to the domain event's Mutate:
	//   func (o Order) Mutate(e OrderEvent) Order { return e.Mutate(o) }
	Mutate(event E) A

	// Changes returns the embedded pending-changes tracker.
	Changes() Changes[ID, E]

	// WithChanges returns a copy of the aggregate with the given Changes.
	WithChanges(Changes[ID, E]) A
}

// ApplyChange mutates the aggregate with the event AND records it as a pending
// change, returning the new aggregate. It is the framework counterpart to
// Koffee's `applyChange`: the domain calls it and never reimplements the
// mutate+record plumbing.
func ApplyChange[ID golphin.AggregateID, E golphin.Event, A EventSourcedAggregate[ID, E, A]](a A, event E) A {
	a = a.Mutate(event)
	return a.WithChanges(a.Changes().Record(event))
}

// ReplayEvents mutates the aggregate with each event in order via Mutate, WITHOUT
// recording them as changes, returning the replayed aggregate.
func ReplayEvents[ID golphin.AggregateID, E golphin.Event, A EventSourcedAggregate[ID, E, A]](a A, events []E) A {
	for _, event := range events {
		a = a.Mutate(event)
	}
	return a
}

// DrainChanges drains the aggregate's pending changes, returning them together
// with a cleared aggregate. It is the internal counterpart to Koffee's
// `collectChanges`; the instance-level sugar is EventSourcedInstance.CollectChanges.
func DrainChanges[ID golphin.AggregateID, E golphin.Event, A EventSourcedAggregate[ID, E, A]](a A) ([]E, A) {
	events, changes := a.Changes().DrainChanges()
	return events, a.WithChanges(changes)
}
