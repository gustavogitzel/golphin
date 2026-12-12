package relay

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/backoff"
)

func TestNewWorkerRequiresStoreAndHandler(t *testing.T) {
	if _, err := NewWorker(WorkerConfig{Handler: HandlerFunc(func(context.Context, []OutboxEntry) error { return nil })}); !errors.Is(err, ErrStoreRequired) {
		t.Fatalf("NewWorker() err = %v, want ErrStoreRequired", err)
	}

	store := &countingStore{}
	if _, err := NewWorker(WorkerConfig{Store: store}); !errors.Is(err, ErrHandlerRequired) {
		t.Fatalf("NewWorker() err = %v, want ErrHandlerRequired", err)
	}
}

func TestNewWorkerDefaults(t *testing.T) {
	store := &countingStore{}
	w, err := NewWorker(WorkerConfig{
		Store:   store,
		Handler: HandlerFunc(func(context.Context, []OutboxEntry) error { return nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	if w.cfg.BatchSize != 100 {
		t.Fatalf("BatchSize = %d, want 100", w.cfg.BatchSize)
	}
	if w.cfg.DefaultDelay == nil || w.cfg.EmptyDelay == nil || w.cfg.ErrorDelay == nil {
		t.Fatal("delays not defaulted")
	}
}

func TestWorkerRunCancellation(t *testing.T) {
	store := &countingStore{}
	w, err := NewWorker(WorkerConfig{
		Store:        store,
		Handler:      HandlerFunc(func(context.Context, []OutboxEntry) error { return nil }),
		EmptyDelay:   backoff.Fixed(time.Millisecond),
		DefaultDelay: backoff.Fixed(time.Millisecond),
		ErrorDelay:   backoff.Fixed(time.Millisecond),
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	// Give the worker a moment to enter the loop, then cancel.
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not stop after cancel")
	}
}

func TestWorkerMiddlewareOrder(t *testing.T) {
	var calls []string
	outer := WorkerMiddleware(func(next WorkerExecuteFunc) WorkerExecuteFunc {
		return func(ctx context.Context) (int, error) {
			calls = append(calls, "outer-before")
			n, err := next(ctx)
			calls = append(calls, "outer-after")
			return n, err
		}
	})
	inner := WorkerMiddleware(func(next WorkerExecuteFunc) WorkerExecuteFunc {
		return func(ctx context.Context) (int, error) {
			calls = append(calls, "inner-before")
			n, err := next(ctx)
			calls = append(calls, "inner-after")
			return n, err
		}
	})

	store := &countingStore{}
	w, err := NewWorker(WorkerConfig{
		Store:       store,
		Handler:     HandlerFunc(func(context.Context, []OutboxEntry) error { return nil }),
		Middlewares: []WorkerMiddleware{outer, inner},
	})
	if err != nil {
		t.Fatal(err)
	}

	_, _ = w.exec(context.Background())

	want := []string{"outer-before", "inner-before", "inner-after", "outer-after"}
	if len(calls) != len(want) {
		t.Fatalf("calls = %v, want %v", calls, want)
	}
	for i := range want {
		if calls[i] != want[i] {
			t.Fatalf("calls[%d] = %q, want %q (got %v)", i, calls[i], want[i], calls)
		}
	}
}

// countingStore is a minimal relay.Store returning zero entries; it counts
// ReadBatch invocations.
type countingStore struct {
	calls int64
}

func (s *countingStore) ReadBatch(_ context.Context, _ int, _ func(context.Context, []OutboxEntry) error) (int, error) {
	atomic.AddInt64(&s.calls, 1)
	return 0, nil
}

var _ Store = (*countingStore)(nil)

func TestRelayLifecycle(t *testing.T) {
	store := &countingStore{}
	r, err := New(Config{
		NumWorkers: 2,
		Store:      store,
		Handler:    HandlerFunc(func(context.Context, []OutboxEntry) error { return nil }),
		EmptyDelay: backoff.Fixed(time.Millisecond),
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Start(ctx); !errors.Is(err, ErrAlreadyStarted) {
		t.Fatalf("second Start() err = %v, want ErrAlreadyStarted", err)
	}

	// Let the workers spin a bit, then stop.
	time.Sleep(20 * time.Millisecond)
	if err := r.Stop(context.Background()); err != nil {
		t.Fatalf("Stop() err = %v", err)
	}

	if got := atomic.LoadInt64(&store.calls); got < 1 {
		t.Fatalf("ReadBatch calls = %d, want >= 1 (workers should have polled)", got)
	}
}

func TestRelayStopBeforeStart(t *testing.T) {
	r, err := New(Config{
		Store:   &countingStore{},
		Handler: HandlerFunc(func(context.Context, []OutboxEntry) error { return nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Stop(context.Background()); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("Stop() before Start err = %v, want ErrNotStarted", err)
	}
}

func TestRelayNewRequiresStoreAndHandler(t *testing.T) {
	if _, err := New(Config{Handler: HandlerFunc(func(context.Context, []OutboxEntry) error { return nil })}); !errors.Is(err, ErrStoreRequired) {
		t.Fatalf("New() err = %v, want ErrStoreRequired", err)
	}
	if _, err := New(Config{Store: &countingStore{}}); !errors.Is(err, ErrHandlerRequired) {
		t.Fatalf("New() err = %v, want ErrHandlerRequired", err)
	}
}

// Compile-time check that a relay.Store returning a version is usable with the
// golphin domain types.
func TestOutboxEntryCarriesAggregateKey(t *testing.T) {
	e := OutboxEntry{
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "42"},
		Version:      golphin.Version(3),
	}
	if e.AggregateKey.String() != "order:42" {
		t.Fatalf("AggregateKey.String() = %q, want %q", e.AggregateKey.String(), "order:42")
	}
	if e.Version.ToInt64() != 3 {
		t.Fatalf("Version.ToInt64() = %d, want 3", e.Version.ToInt64())
	}
}
