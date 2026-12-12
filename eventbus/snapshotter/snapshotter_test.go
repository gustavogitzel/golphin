package snapshotter

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
)

type testID string

func (id testID) String() string        { return string(id) }
func (id testID) AggregateType() string { return "order" }

type testEvent struct {
	aggregateID golphin.AggregateID
	eventID     golphin.EventID
	eventType   string
	occurredOn  time.Time
	metadata    map[string]string
}

func (e testEvent) AggregateID() golphin.AggregateID { return e.aggregateID }
func (e testEvent) EventID() golphin.EventID         { return e.eventID }
func (e testEvent) EventType() string                { return e.eventType }
func (e testEvent) OccurredOn() time.Time            { return e.occurredOn }
func (e testEvent) Metadata() map[string]string      { return e.metadata }

func newTestEvent(id testID) testEvent {
	return testEvent{
		aggregateID: id,
		eventID:     golphin.NewEventID(),
		eventType:   "order_created",
		occurredOn:  time.Now(),
		metadata:    map[string]string{},
	}
}

type stubSnapshotter struct {
	ids []golphin.AggregateID
	err error
}

func (s *stubSnapshotter) TakeSnapshotIfNeeded(_ context.Context, aggregateID golphin.AggregateID) error {
	s.ids = append(s.ids, aggregateID)
	return s.err
}

func TestSnapshotterEventHandlerDelegates(t *testing.T) {
	stub := &stubSnapshotter{}
	handler := NewSnapshotterEventHandler(stub)

	id := testID("o1")
	if err := handler.Handle(context.Background(), newTestEvent(id)); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(stub.ids) != 1 {
		t.Fatalf("snapshotter called %d times, want 1", len(stub.ids))
	}
	if got := stub.ids[0]; got != id {
		t.Fatalf("aggregate id = %v, want %v", got, id)
	}
}

func TestSnapshotterEventHandlerPropagatesError(t *testing.T) {
	stub := &stubSnapshotter{err: errors.New("boom")}
	handler := NewSnapshotterEventHandler(stub)

	err := handler.Handle(context.Background(), newTestEvent(testID("o1")))
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected snapshotter error to propagate, got %v", err)
	}
}

func TestSnapshotterEventStreamHandlerDelegates(t *testing.T) {
	stub := &stubSnapshotter{}
	handler := NewSnapshotterEventStreamHandler[testID, testEvent](stub)

	id := testID("o1")
	esv := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: id,
		Version:     golphin.StartVersion,
		Events:      []testEvent{newTestEvent(id)},
	}
	if err := handler.Handle(context.Background(), esv); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(stub.ids) != 1 {
		t.Fatalf("snapshotter called %d times, want 1", len(stub.ids))
	}
	if got := stub.ids[0]; got != id {
		t.Fatalf("aggregate id = %v, want %v", got, id)
	}
}

func TestSnapshotterEventStreamHandlerPropagatesError(t *testing.T) {
	stub := &stubSnapshotter{err: errors.New("boom")}
	handler := NewSnapshotterEventStreamHandler[testID, testEvent](stub)

	esv := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: testID("o1"),
		Version:     golphin.StartVersion,
		Events:      []testEvent{newTestEvent(testID("o1"))},
	}
	err := handler.Handle(context.Background(), esv)
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected snapshotter error to propagate, got %v", err)
	}
}
