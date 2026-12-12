package golphin

import (
	"time"
	"uuid"
)

// EventID is a unique identifier for a domain event.
type EventID string

// NewEventID generates a new EventID (UUID v4).
func NewEventID() EventID {
	return EventID(uuid.NewV4().String())
}

// Event is the base (non-generic) interface for every domain event.
// Infrastructure (store, serialization, registry) sees this type. The user's
// domain defines sealed unions (e.g. OrderEvent) that embed it plus a marker
// method to close the set of variants.
// Event type is NOT routed by a string: registries route by reflect.Type
// (see eventbus/commandbus), and the aggregate name comes from the registry.
type Event interface {
	AggregateID() AggregateID
	EventID() EventID
	OccurredOn() time.Time
	Metadata() map[string]string
}

// MutableMetadataEvent is implemented by domain events whose metadata can be
// extended immutably. It lets a handler tag an event (e.g. "internalized"="true")
// before re-dispatching it, without mutating the original.
// AppendMetadata returns the concrete event type E (not an interface), so callers
// chain appends without a runtime cast back to E.
type MutableMetadataEvent[E any] interface {
	Event
	AppendMetadata(key, value string) E
}
