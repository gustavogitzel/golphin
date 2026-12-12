package inmemory

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/projection"
)

func TestGetUnknownSubscriptionReturnsZeroCheckpoint(t *testing.T) {
	s := NewCheckpointStore()

	cp, err := s.Get(context.Background(), "order-summary")
	if err != nil {
		t.Fatalf("Get() error = %v, want nil", err)
	}
	if cp.LastGlobalID != 0 {
		t.Fatalf("Get() LastGlobalID = %d, want 0", cp.LastGlobalID)
	}
	if !cp.UpdatedAt.IsZero() {
		t.Fatalf("Get() UpdatedAt = %v, want zero", cp.UpdatedAt)
	}
}

func TestSetThenGetRoundTrip(t *testing.T) {
	s := NewCheckpointStore()
	now := time.Now().UTC()

	want := projection.Checkpoint{LastGlobalID: 42, UpdatedAt: now}
	if err := s.Set(context.Background(), "order-summary", want); err != nil {
		t.Fatalf("Set() error = %v", err)
	}

	got, err := s.Get(context.Background(), "order-summary")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got.LastGlobalID != want.LastGlobalID {
		t.Fatalf("Get() LastGlobalID = %d, want %d", got.LastGlobalID, want.LastGlobalID)
	}
	if !got.UpdatedAt.Equal(want.UpdatedAt) {
		t.Fatalf("Get() UpdatedAt = %v, want %v", got.UpdatedAt, want.UpdatedAt)
	}
}

func TestSubscriptionsAreIndependent(t *testing.T) {
	s := NewCheckpointStore()

	if err := s.Set(context.Background(), "a", projection.Checkpoint{LastGlobalID: 10}); err != nil {
		t.Fatalf("Set(a) error = %v", err)
	}

	cp, err := s.Get(context.Background(), "b")
	if err != nil {
		t.Fatalf("Get(b) error = %v", err)
	}
	if cp.LastGlobalID != 0 {
		t.Fatalf("Get(b) LastGlobalID = %d, want 0 (independent)", cp.LastGlobalID)
	}
}

func TestConcurrentGetSet(t *testing.T) {
	s := NewCheckpointStore()

	const (
		goroutines = 100
		perWorker  = 100
	)

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			name := projection.SubscriptionName(string(rune('a' + g%26)))
			for i := 0; i < perWorker; i++ {
				if i%2 == 0 {
					_ = s.Set(context.Background(), name, projection.Checkpoint{LastGlobalID: int64(i), UpdatedAt: time.Now()})
				} else {
					_, _ = s.Get(context.Background(), name)
				}
			}
		}(g)
	}
	wg.Wait()

	// After the storm, every touched subscription must hold a valid checkpoint
	// (no torn state).
	for _, name := range []string{"a", "b", "c", "d", "e", "f"} {
		cp, err := s.Get(context.Background(), projection.SubscriptionName(name))
		if err != nil {
			t.Fatalf("Get(%s) error = %v", name, err)
		}
		if cp.LastGlobalID < 0 {
			t.Fatalf("Get(%s) LastGlobalID = %d, want >= 0", name, cp.LastGlobalID)
		}
	}
}
