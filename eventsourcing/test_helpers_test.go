package eventsourcing

import (
	"time"

	"github.com/gustavogitzel/golphin"
)

type testID string

func (id testID) String() string { return string(id) }

type testEvent struct {
	aggregateID testID
	eventID     golphin.EventID
	occurredOn  time.Time
	Data        string `json:"data"`
}

func (e testEvent) AggregateID() golphin.AggregateID { return e.aggregateID }
func (e testEvent) EventID() golphin.EventID         { return e.eventID }
func (e testEvent) OccurredOn() time.Time            { return e.occurredOn }
func (e testEvent) Metadata() map[string]string      { return nil }

func newTestEvent(id testID, data string) testEvent {
	return testEvent{aggregateID: id, eventID: golphin.NewEventID(), occurredOn: time.Now(), Data: data}
}

// testAggregateRoot is a serializable aggregate root: identity + state, plus the
// embedded Changes tracker (unexported, so it is never serialized). It derives
// state from events by concatenating their data.
type testAggregateRoot struct {
	changes Changes[testID, testEvent]
	id      testID
	state   string
}

func (a *testAggregateRoot) ID() testID { return a.id }

func newTestAggregateRoot(id testID, state string) *testAggregateRoot {
	return &testAggregateRoot{id: id, state: state}
}

// Mutate derives the next state by concatenating the event data. The id is
// taken from the event, so a Zero root (empty id) becomes the aggregate id on
// the first replayed event — mirroring how a domain create event carries the id.
func (a *testAggregateRoot) Mutate(event testEvent) *testAggregateRoot {
	return &testAggregateRoot{changes: a.changes, id: event.aggregateID, state: a.state + event.Data}
}

// Changes returns the embedded pending-changes tracker.
func (a *testAggregateRoot) Changes() Changes[testID, testEvent] { return a.changes }

// WithChanges returns a copy of the root with the given pending-changes tracker.
func (a *testAggregateRoot) WithChanges(c Changes[testID, testEvent]) *testAggregateRoot {
	a.changes = c
	return a
}

// Compile-time interface compliance.
var _ EventSourcedAggregate[testID, testEvent, *testAggregateRoot] = (*testAggregateRoot)(nil)
