// Package golphin is the DDD core of the framework: aggregate identity and
// roots, domain events and event streams, repositories and the event-stream
// collector, plus the shared errors.
package golphin

// AggregateRoot is the consistency boundary with identity.
// It carries only the id. It has no events nor change mechanics: those live in
// EventDriven (state-based, emits events) and, in a future scope, EventSourced.
type AggregateRoot[ID AggregateID] interface {
	ID() ID
}
