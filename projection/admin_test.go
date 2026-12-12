package projection

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestReplayResetsCheckpointAndCallsResetFn(t *testing.T) {
	m := newTestManager(t, &sliceSource{}, decode)

	var resetCalls int
	spy := &spyProjection{}
	m.Register("s", spy, func(context.Context) error { resetCalls++; return nil })

	// Seed a checkpoint so we can observe it being zeroed.
	if err := m.checkpoints.Set(context.Background(), "s", Checkpoint{LastGlobalID: 42, UpdatedAt: time.Now().UTC()}); err != nil {
		t.Fatalf("checkpoint Set() error = %v", err)
	}

	if err := m.Replay(context.Background(), "s"); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if resetCalls != 1 {
		t.Fatalf("resetFn calls = %d, want 1", resetCalls)
	}
	cp, err := m.checkpoints.Get(context.Background(), "s")
	if err != nil {
		t.Fatalf("checkpoint Get() error = %v", err)
	}
	if cp.LastGlobalID != 0 {
		t.Fatalf("checkpoint LastGlobalID = %d, want 0 (replay)", cp.LastGlobalID)
	}
}

func TestReplayWithoutResetFnStillZeroesCheckpoint(t *testing.T) {
	m := newTestManager(t, &sliceSource{}, decode)
	m.Register("s", &spyProjection{}, nil)

	if err := m.checkpoints.Set(context.Background(), "s", Checkpoint{LastGlobalID: 7}); err != nil {
		t.Fatalf("checkpoint Set() error = %v", err)
	}
	if err := m.Replay(context.Background(), "s"); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	cp, _ := m.checkpoints.Get(context.Background(), "s")
	if cp.LastGlobalID != 0 {
		t.Fatalf("checkpoint LastGlobalID = %d, want 0", cp.LastGlobalID)
	}
}

func TestReplayUnknownSubscription(t *testing.T) {
	m := newTestManager(t, &sliceSource{}, decode)
	if err := m.Replay(context.Background(), "unknown"); !errors.Is(err, ErrSubscriptionNotFound) {
		t.Fatalf("Replay() error = %v, want %v", err, ErrSubscriptionNotFound)
	}
}

func TestStatusListsSubscriptionsWithLag(t *testing.T) {
	m := newTestManager(t, &sliceSource{records: []EventRecord{rec(1, "a", 1), rec(2, "a", 2)}, head: 10}, decode)
	m.Register("a", &spyProjection{}, nil)
	m.Register("b", &spyProjection{}, nil)

	// Advance subscription "a" to checkpoint 2 (leaving lag = 10 - 2 = 8).
	if err := m.checkpoints.Set(context.Background(), "a", Checkpoint{LastGlobalID: 2}); err != nil {
		t.Fatalf("checkpoint Set() error = %v", err)
	}

	statuses, err := m.Status(context.Background())
	if err != nil {
		t.Fatalf("Status() error = %v", err)
	}
	if len(statuses) != 2 {
		t.Fatalf("Status() len = %d, want 2", len(statuses))
	}

	// Stable name-sorted order.
	if statuses[0].Name != "a" || statuses[1].Name != "b" {
		t.Fatalf("Status() order = [%s %s], want [a b]", statuses[0].Name, statuses[1].Name)
	}
	if statuses[0].LastGlobalID != 2 || statuses[0].Lag != 8 {
		t.Fatalf("Status(a) = %+v, want LastGlobalID=2 Lag=8", statuses[0])
	}
	// "b" never advanced: checkpoint 0, lag 10.
	if statuses[1].LastGlobalID != 0 || statuses[1].Lag != 10 {
		t.Fatalf("Status(b) = %+v, want LastGlobalID=0 Lag=10", statuses[1])
	}
}

func TestStatusNoHeadReportsZeroLag(t *testing.T) {
	// sliceSource always has a Head; use a source without it to verify lag stays 0.
	m := newTestManager(t, &headlessSource{}, decode)
	m.Register("s", &spyProjection{}, nil)

	statuses, err := m.Status(context.Background())
	if err != nil {
		t.Fatalf("Status() error = %v", err)
	}
	if len(statuses) != 1 || statuses[0].Lag != 0 {
		t.Fatalf("Status() = %+v, want single entry with Lag=0", statuses)
	}
}

// headlessSource implements only Source (no HeadProvider).
type headlessSource struct{}

func (headlessSource) ReadAfter(context.Context, int64, int) ([]EventRecord, error) { return nil, nil }
