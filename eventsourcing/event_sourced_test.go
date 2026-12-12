package eventsourcing

import "testing"

func TestReplayEvents(t *testing.T) {
	root := newTestAggregateRoot(testID("order-1"), "")
	events := []testEvent{
		newTestEvent(testID("order-1"), "a"),
		newTestEvent(testID("order-1"), "b"),
		newTestEvent(testID("order-1"), "c"),
	}

	replayed := ReplayEvents(root, events)
	if replayed.state != "abc" {
		t.Fatalf("replayed state = %q, want abc", replayed.state)
	}
}

func TestReplayEventsEmpty(t *testing.T) {
	root := newTestAggregateRoot(testID("order-1"), "initial")
	replayed := ReplayEvents(root, nil)
	if replayed.state != "initial" {
		t.Fatalf("replayed state = %q, want initial", replayed.state)
	}
}
