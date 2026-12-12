package golphin

import "time"

// testID is a concrete AggregateID for tests.
type testID string

func (id testID) String() string { return string(id) }

// orderID is an AggregateID whose type is "order".
type orderID string

func (id orderID) String() string { return string(id) }

// testEvent is a concrete Event for tests.
type testEvent struct {
	aggregateID testID
	eventID     EventID
	occurredOn  time.Time
	metadata    map[string]string
}

func (e testEvent) AggregateID() AggregateID { return e.aggregateID }
func (e testEvent) EventID() EventID         { return e.eventID }
func (e testEvent) OccurredOn() time.Time    { return e.occurredOn }
func (e testEvent) Metadata() map[string]string {
	return e.metadata
}

func newTestEvent(aggregateID testID) testEvent {
	return testEvent{
		aggregateID: aggregateID,
		eventID:     NewEventID(),
		occurredOn:  time.Now(),
		metadata:    map[string]string{"key": "value"},
	}
}

// testRoot is a concrete AggregateRoot for tests.
type testRoot struct {
	id testID
}

func (r testRoot) ID() testID { return r.id }

// Compile-time interface compliance.
var (
	_ AggregateRoot[testID] = testRoot{}
	_ Event                 = testEvent{}
)
