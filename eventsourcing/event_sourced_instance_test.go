package eventsourcing

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
)

func TestNewEventSourcedInstance(t *testing.T) {
	root := newTestAggregateRoot(testID("order-1"), "")
	instance := NewEventSourcedInstance(root, golphin.MinVersion)

	if instance.Version != golphin.MinVersion {
		t.Fatalf("Version = %d, want %d", instance.Version, golphin.MinVersion)
	}
	if instance.Root.state != "" {
		t.Fatalf("Root state = %q, want empty", instance.Root.state)
	}
	if instance.LoadedEventStream.TotalEvents() != 0 {
		t.Fatal("LoadedEventStream must be empty")
	}
	if instance.Root.Changes().HasChanges() {
		t.Fatal("new instance must have no changes")
	}
}

func TestInstanceMutate(t *testing.T) {
	root := newTestAggregateRoot(testID("order-1"), "x")
	instance := NewEventSourcedInstance(root, 5)

	mutated := instance.Mutate(func(r *testAggregateRoot) *testAggregateRoot {
		return ApplyChange(r, newTestEvent(testID("order-1"), "y"))
	})
	if mutated.Root.state != "xy" {
		t.Fatalf("state = %q, want xy", mutated.Root.state)
	}
	if mutated.Version != 5 {
		t.Fatalf("Version = %d, want 5", mutated.Version)
	}
	if !mutated.Root.Changes().HasChanges() {
		t.Fatal("mutate must record the change applied by the domain")
	}
}

func TestInstanceReplay(t *testing.T) {
	root := newTestAggregateRoot(testID("order-1"), "")
	instance := NewEventSourcedInstance(root, golphin.MinVersion)

	stream := golphin.NewEventStream[testID, testEvent](testID("order-1"))
	esv1 := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: testID("order-1"), Version: 1, Events: []testEvent{newTestEvent(testID("order-1"), "a")},
	}
	esv2 := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: testID("order-1"), Version: 2, Events: []testEvent{newTestEvent(testID("order-1"), "b")},
	}
	stream, _ = stream.Add(esv1)
	stream, _ = stream.Add(esv2)

	replayed := instance.Replay(context.Background(), stream)
	if replayed.Root.state != "ab" {
		t.Fatalf("state = %q, want ab", replayed.Root.state)
	}
	if replayed.Version != 2 {
		t.Fatalf("Version = %d, want 2", replayed.Version)
	}
	if replayed.LoadedEventStream.TotalEvents() != 2 {
		t.Fatalf("loaded stream events = %d, want 2", replayed.LoadedEventStream.TotalEvents())
	}
	if replayed.Root.Changes().HasChanges() {
		t.Fatal("Replay must not record changes")
	}
}

func TestInstanceCollectChanges(t *testing.T) {
	root := newTestAggregateRoot(testID("order-1"), "")
	instance := NewEventSourcedInstance(root, 1)
	instance = instance.Mutate(func(r *testAggregateRoot) *testAggregateRoot {
		return ApplyChange(r, newTestEvent(testID("order-1"), "a"))
	})

	var captured golphin.EventStreamVersion[testID, testEvent]
	collector := func(_ context.Context, esv golphin.EventStreamVersion[testID, testEvent]) error {
		captured = esv
		return nil
	}

	result, err := instance.CollectChanges(context.Background(), collector)
	if err != nil {
		t.Fatalf("CollectChanges: %v", err)
	}
	if captured.Version != 2 {
		t.Fatalf("captured version = %d, want 2", captured.Version)
	}
	if result.Version != 2 {
		t.Fatalf("result version = %d, want 2", result.Version)
	}
	if result.LoadedEventStream.TotalEvents() != 1 {
		t.Fatalf("loaded events = %d, want 1", result.LoadedEventStream.TotalEvents())
	}
	if result.Root.Changes().HasChanges() {
		t.Fatal("CollectChanges must clear pending changes")
	}
}

func TestInstanceCollectChangesNoChanges(t *testing.T) {
	root := newTestAggregateRoot(testID("order-1"), "")
	instance := NewEventSourcedInstance(root, 3)

	called := false
	collector := func(_ context.Context, _ golphin.EventStreamVersion[testID, testEvent]) error {
		called = true
		return nil
	}
	result, err := instance.CollectChanges(context.Background(), collector)
	if err != nil {
		t.Fatalf("CollectChanges: %v", err)
	}
	if called {
		t.Fatal("collector must not be called with no changes")
	}
	if result.Version != 3 {
		t.Fatalf("version = %d, want 3", result.Version)
	}
}

func TestInstanceCollectChangesError(t *testing.T) {
	root := newTestAggregateRoot(testID("order-1"), "")
	instance := NewEventSourcedInstance(root, 1)
	instance = instance.Mutate(func(r *testAggregateRoot) *testAggregateRoot {
		return ApplyChange(r, newTestEvent(testID("order-1"), "a"))
	})

	collector := func(_ context.Context, _ golphin.EventStreamVersion[testID, testEvent]) error {
		return errors.New("boom")
	}
	_, err := instance.CollectChanges(context.Background(), collector)
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected collector error to propagate, got %v", err)
	}
}
