package golphin

import "context"

// EventDriven is the mixin for state-based aggregates that EMIT change events.
// The aggregate keeps its own state; ApplyChange only records the event.
// Deriving state FROM events is EventSourced's job (future scope).
//
// Unlike the event-sourced aggregates (Changes / Order), which are immutable
// values with copy-on-write (value receivers), EventDriven is a mutable mixin:
// its state lives here and changes accumulate in place, so its methods use
// pointer receivers and NewEventDriven returns a pointer.
type EventDriven[ID AggregateID, E Event] struct {
	id      ID
	changes []E
}

// NewEventDriven creates the mixin with the aggregate's id.
func NewEventDriven[ID AggregateID, E Event](id ID) *EventDriven[ID, E] {
	return &EventDriven[ID, E]{id: id}
}

// ID returns the aggregate identity.
func (d *EventDriven[ID, E]) ID() ID { return d.id }

// HasChanges reports whether there are uncollected events.
func (d *EventDriven[ID, E]) HasChanges() bool { return len(d.changes) > 0 }

// ApplyChange records a change event.
func (d *EventDriven[ID, E]) ApplyChange(e E) { d.changes = append(d.changes, e) }

// CollectChanges returns the accumulated events (in order) and clears the
// buffer. It returns a copy — mutating the result does not affect the state.
func (d *EventDriven[ID, E]) CollectChanges() []E {
	out := make([]E, len(d.changes))
	copy(out, d.changes)
	d.changes = nil
	return out
}

// CollectChangesInto builds the EventStreamVersion of the next version and
// hands it to the collector. Returns the new version. If there are no changes,
// the collector is not invoked and the current version is returned.
func (d *EventDriven[ID, E]) CollectChangesInto(
	ctx context.Context,
	version Version,
	collector EventStreamCollector[ID, E],
) (Version, error) {
	if !d.HasChanges() {
		return version, nil
	}
	next := version.Inc()
	esv := EventStreamVersion[ID, E]{
		AggregateID: d.id,
		Version:     next,
		Events:      d.CollectChanges(),
	}
	if err := collector(ctx, esv); err != nil {
		return version, err
	}
	return next, nil
}
