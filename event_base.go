package golphin

import "time"

// EventBase is the shared event envelope: identity, timestamp and metadata.
// Concrete events embed it and only implement AggregateID() (which carries the
// aggregate id) plus their own payload fields, avoiding re-implementing the
// Event plumbing. OccurredOn is stored as a time.Time; a domain that prefers a
// unix-millis int64 (e.g. for an Avro field) can adapt it in its own base.
type EventBase struct {
	EventIDValue    EventID
	OccurredOnValue time.Time
	MetadataValue   map[string]string
}

// EventID implements Event.
func (b EventBase) EventID() EventID { return b.EventIDValue }

// OccurredOn implements Event.
func (b EventBase) OccurredOn() time.Time { return b.OccurredOnValue }

// Metadata implements Event.
func (b EventBase) Metadata() map[string]string { return b.MetadataValue }

// NewEventBase builds an EventBase with a fresh event id and the current time.
func NewEventBase() EventBase {
	return EventBase{
		EventIDValue:    NewEventID(),
		OccurredOnValue: time.Now(),
		MetadataValue:   map[string]string{},
	}
}
