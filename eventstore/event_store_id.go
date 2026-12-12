package eventstore

// EventStoreID identifies an event store.
type EventStoreID string

// String returns the id value.
func (id EventStoreID) String() string { return string(id) }
