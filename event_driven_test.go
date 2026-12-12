package golphin

import (
	"context"
	"testing"
)

func TestEventDrivenCollectChanges(t *testing.T) {
	d := NewEventDriven[testID, testEvent](testID("order-1"))
	if d.HasChanges() {
		t.Fatal("new mixin must have no changes")
	}

	d.ApplyChange(newTestEvent(testID("order-1")))
	d.ApplyChange(newTestEvent(testID("order-1")))
	if !d.HasChanges() {
		t.Fatal("expected changes after ApplyChange")
	}

	changes := d.CollectChanges()
	if len(changes) != 2 {
		t.Fatalf("CollectChanges() length = %d, want 2", len(changes))
	}
	if d.HasChanges() {
		t.Fatal("CollectChanges must clear the buffer")
	}
	if len(d.CollectChanges()) != 0 {
		t.Fatal("second CollectChanges must be empty")
	}
}

func TestEventDrivenCollectChangesInto(t *testing.T) {
	d := NewEventDriven[testID, testEvent](testID("order-1"))
	d.ApplyChange(newTestEvent(testID("order-1")))

	var captured EventStreamVersion[testID, testEvent]
	collector := func(_ context.Context, esv EventStreamVersion[testID, testEvent]) error {
		captured = esv
		return nil
	}

	next, err := d.CollectChangesInto(context.Background(), MinVersion, collector)
	if err != nil {
		t.Fatalf("CollectChangesInto unexpected error: %v", err)
	}
	if next != StartVersion {
		t.Fatalf("next version = %d, want %d", next, StartVersion)
	}
	if captured.Version != StartVersion {
		t.Fatalf("captured version = %d, want %d", captured.Version, StartVersion)
	}
	if captured.AggregateID.String() != "order-1" {
		t.Fatalf("captured aggregateID = %q, want %q", captured.AggregateID.String(), "order-1")
	}
	if len(captured.Events) != 1 {
		t.Fatalf("captured events length = %d, want 1", len(captured.Events))
	}
}

func TestEventDrivenCollectChangesIntoNoChanges(t *testing.T) {
	d := NewEventDriven[testID, testEvent](testID("order-1"))

	called := false
	collector := func(_ context.Context, _ EventStreamVersion[testID, testEvent]) error {
		called = true
		return nil
	}

	next, err := d.CollectChangesInto(context.Background(), Version(7), collector)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if next != Version(7) {
		t.Fatalf("next version = %d, want 7", next)
	}
	if called {
		t.Fatal("collector must not be called when there are no changes")
	}
}

func TestEventDrivenID(t *testing.T) {
	d := NewEventDriven[testID, testEvent](testID("order-1"))
	if got := d.ID().String(); got != "order-1" {
		t.Fatalf("ID() = %q, want %q", got, "order-1")
	}
}
