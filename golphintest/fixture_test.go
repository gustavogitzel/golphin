package golphintest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/eventsourcing"
	"github.com/gustavogitzel/golphin/golphintest"
)

// --- fake aggregate: a counter that concatenates event data ---

type testID string

func (id testID) String() string { return string(id) }

// testEventBase carries the technical fields, so the concrete testEvent can
// define the EventID()/OccurredOn() methods without a field/method name clash
// (mirroring the Order domain's OrderEventBase/OrderCreated split).
type testEventBase struct {
	ID         testID
	EventID    golphin.EventID
	OccurredOn time.Time
}

type testEvent struct {
	testEventBase
	Data string
}

func (e testEvent) AggregateID() golphin.AggregateID { return e.ID }
func (e testEvent) EventID() golphin.EventID         { return e.testEventBase.EventID }
func (e testEvent) OccurredOn() time.Time            { return e.testEventBase.OccurredOn }
func (e testEvent) Metadata() map[string]string      { return nil }

func newTestEvent(id testID, data string) testEvent {
	return testEvent{testEventBase: testEventBase{ID: id, EventID: golphin.NewEventID(), OccurredOn: time.Now()}, Data: data}
}

// wantEvent builds an expected event with only the business payload set (the
// fixture ignores the technical EventID/OccurredOn fields).
func wantEvent(data string) testEvent {
	return testEvent{testEventBase: testEventBase{ID: "acc-1"}, Data: data}
}

type testAggregate struct {
	changes eventsourcing.Changes[testID, testEvent]
	id      testID
	state   string
}

func (a *testAggregate) ID() testID { return a.id }
func (a *testAggregate) Mutate(e testEvent) *testAggregate {
	return &testAggregate{changes: a.changes, id: e.ID, state: a.state + e.Data}
}
func (a *testAggregate) Changes() eventsourcing.Changes[testID, testEvent] { return a.changes }
func (a *testAggregate) WithChanges(c eventsourcing.Changes[testID, testEvent]) *testAggregate {
	a.changes = c
	return a
}

func (a *testAggregate) increment(data string) *testAggregate {
	return eventsourcing.ApplyChange(a, newTestEvent(a.id, data))
}

func zero() *testAggregate { return &testAggregate{} }

// --- fake command ---

type testCommand struct{ id testID }

func (c testCommand) AggregateID() golphin.AggregateID { return c.id }
func (c testCommand) CommandID() commandbus.CommandID  { return commandbus.NewCommandID() }
func (c testCommand) CreatedOn() time.Time             { return time.Now() }
func (c testCommand) Metadata() map[string]string      { return nil }

// --- AggregateFixture ---

func TestAggregateFixtureGivenWhenExpectEvents(t *testing.T) {
	golphintest.NewAggregateFixture[testID, testEvent, *testAggregate](t, zero).
		Given(newTestEvent("acc-1", "a")).
		When(func(a *testAggregate) *testAggregate { return a.increment("b") }).
		ExpectEvents(wantEvent("b"))
}

func TestAggregateFixtureExpectState(t *testing.T) {
	golphintest.NewAggregateFixture[testID, testEvent, *testAggregate](t, zero).
		Given(newTestEvent("acc-1", "a")).
		When(func(a *testAggregate) *testAggregate { return a.increment("b") }).
		ExpectEvents(wantEvent("b")).
		ExpectState(func(a *testAggregate) error {
			if a.state != "ab" {
				t.Errorf("state = %q, want ab", a.state)
			}
			return nil
		})
}

func TestAggregateFixtureExpectNoEvents(t *testing.T) {
	golphintest.NewAggregateFixture[testID, testEvent, *testAggregate](t, zero).
		Given(newTestEvent("acc-1", "a")).
		When(func(a *testAggregate) *testAggregate { return a }).
		ExpectNoEvents()
}

// --- CommandFixture ---

func incrementHandler() *eventsourcing.EventSourcedCommandHandler[testCommand, any, testID, testEvent, *testAggregate] {
	return &eventsourcing.EventSourcedCommandHandler[testCommand, any, testID, testEvent, *testAggregate]{
		HandleCommand: func(_ context.Context, _ testCommand, instance *eventsourcing.EventSourcedInstance[testID, testEvent, *testAggregate]) (any, error) {
			*instance = instance.Mutate(func(a *testAggregate) *testAggregate { return a.increment("b") })
			return "ok", nil
		},
	}
}

func TestCommandFixtureGivenWhenExpectEvents(t *testing.T) {
	golphintest.NewCommandFixture[testID, testEvent, *testAggregate, testCommand, any](t, zero, incrementHandler()).
		Given(newTestEvent("acc-1", "a")).
		When(testCommand{id: "acc-1"}).
		ExpectEvents(wantEvent("b")).
		ExpectResult(func(r any) error {
			if r != "ok" {
				t.Errorf("result = %v, want ok", r)
			}
			return nil
		})
}

func TestCommandFixtureExpectError(t *testing.T) {
	boom := errors.New("boom")
	h := &eventsourcing.EventSourcedCommandHandler[testCommand, any, testID, testEvent, *testAggregate]{
		HandleCommand: func(context.Context, testCommand, *eventsourcing.EventSourcedInstance[testID, testEvent, *testAggregate]) (any, error) {
			return nil, boom
		},
	}
	golphintest.NewCommandFixture[testID, testEvent, *testAggregate, testCommand, any](t, zero, h).
		Given(newTestEvent("acc-1", "a")).
		When(testCommand{id: "acc-1"}).
		ExpectError(boom).
		ExpectNoEvents()
}
