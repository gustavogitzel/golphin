package eventbus

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
)

func handledEventStreamVersion() HandledEventStreamVersion[testAggregateID, testEvent] {
	esv := newTestEventStreamVersion()
	return HandledEventStreamVersion[testAggregateID, testEvent]{
		Dispatched: DispatchedEventStreamVersion[testAggregateID, testEvent]{
			EventStreamVersion: esv,
			DispatchedOn:       time.Now(),
			AggregateKey:       golphin.AggregateKey{AggregateType: "order", AggregateID: "1"},
		},
		HandledOn: time.Now(),
	}
}

func TestStreamHandlerRegistryHandle(t *testing.T) {
	handler := &stubStreamHandler[testAggregateID, testEvent]{}
	registry, err := NewEventStreamHandlerRegistry(WithStreamHandler(reflect.TypeOf(testEvent{}), handler))
	if err != nil {
		t.Fatalf("NewEventStreamHandlerRegistry: %v", err)
	}

	if err := registry.Handle(context.Background(), handledEventStreamVersion()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(handler.handled) != 1 {
		t.Fatalf("handler called %d times, want 1", len(handler.handled))
	}
}

func TestStreamHandlerRegistryNotFound(t *testing.T) {
	registry, _ := NewEventStreamHandlerRegistry[testAggregateID, testEvent]()

	err := registry.Handle(context.Background(), handledEventStreamVersion())
	if err == nil {
		t.Fatal("Handle without handler must fail")
	}
	var notFound EventStreamHandlerNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected EventStreamHandlerNotFoundError, got %v", err)
	}
}

func TestStreamHandlerRegistryDefaultHandler(t *testing.T) {
	handler := &stubStreamHandler[testAggregateID, testEvent]{}
	registry, err := NewEventStreamHandlerRegistry(WithDefaultStreamHandler(handler))
	if err != nil {
		t.Fatalf("NewEventStreamHandlerRegistry: %v", err)
	}

	// default handler matches ANY event type
	if err := registry.Handle(context.Background(), handledEventStreamVersion()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(handler.handled) != 1 {
		t.Fatalf("default handler called %d times, want 1", len(handler.handled))
	}
}

func TestStreamHandlerRegistryFanOut(t *testing.T) {
	var mu sync.Mutex
	var handled []golphin.EventStreamVersion[testAggregateID, testEvent]
	mk := func() EventStreamHandler[testAggregateID, testEvent] {
		return streamHandlerFunc[testAggregateID, testEvent](func(_ context.Context, esv golphin.EventStreamVersion[testAggregateID, testEvent]) error {
			mu.Lock()
			handled = append(handled, esv)
			mu.Unlock()
			return nil
		})
	}

	registry, err := NewEventStreamHandlerRegistry(
		WithStreamHandler(reflect.TypeOf(testEvent{}), mk()),
		WithStreamHandler(reflect.TypeOf(testEvent{}), mk()),
	)
	if err != nil {
		t.Fatalf("NewEventStreamHandlerRegistry: %v", err)
	}

	if err := registry.Handle(context.Background(), handledEventStreamVersion()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(handled) != 2 {
		t.Fatalf("handlers ran %d times, want 2", len(handled))
	}
}

func TestStreamHandlerRegistryFirstErrorWinsAndContinues(t *testing.T) {
	boom := errors.New("boom")
	var wg sync.WaitGroup
	wg.Add(2)

	failing := streamHandlerFunc[testAggregateID, testEvent](func(_ context.Context, _ golphin.EventStreamVersion[testAggregateID, testEvent]) error {
		wg.Done()
		return boom
	})
	ok := streamHandlerFunc[testAggregateID, testEvent](func(_ context.Context, _ golphin.EventStreamVersion[testAggregateID, testEvent]) error {
		wg.Done()
		return nil
	})

	registry, _ := NewEventStreamHandlerRegistry(
		WithStreamHandler(reflect.TypeOf(testEvent{}), failing),
		WithStreamHandler(reflect.TypeOf(testEvent{}), ok),
	)

	err := registry.Handle(context.Background(), handledEventStreamVersion())
	if !errors.Is(err, boom) {
		t.Fatalf("expected boom, got %v", err)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("both handlers must run even when one fails")
	}
}

func TestStreamHandlerRegistryMiddleware(t *testing.T) {
	var calls int
	middleware := EventStreamHandlerMiddleware[testAggregateID, testEvent](func(next EventStreamHandleFunc[testAggregateID, testEvent]) EventStreamHandleFunc[testAggregateID, testEvent] {
		return func(ctx context.Context, esv HandledEventStreamVersion[testAggregateID, testEvent]) error {
			calls++
			return next(ctx, esv)
		}
	})
	registry, _ := NewEventStreamHandlerRegistry(
		WithStreamHandler(reflect.TypeOf(testEvent{}), &stubStreamHandler[testAggregateID, testEvent]{}),
		WithStreamHandlerMiddleware(middleware),
	)

	if err := registry.Handle(context.Background(), handledEventStreamVersion()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if calls != 1 {
		t.Fatalf("middleware calls = %d, want 1", calls)
	}
}

func TestStreamHandlerRegistryEmptyEvents(t *testing.T) {
	registry, _ := NewEventStreamHandlerRegistry[testAggregateID, testEvent]()

	empty := handledEventStreamVersion()
	empty.Dispatched.EventStreamVersion.Events = nil

	if err := registry.Handle(context.Background(), empty); err != nil {
		t.Fatalf("Handle with no events must be a no-op, got %v", err)
	}
}

// streamHandlerFunc adapts a func to the EventStreamHandler interface for tests.
type streamHandlerFunc[ID golphin.AggregateID, E golphin.Event] func(ctx context.Context, esv golphin.EventStreamVersion[ID, E]) error

func (f streamHandlerFunc[ID, E]) Handle(ctx context.Context, esv golphin.EventStreamVersion[ID, E]) error {
	return f(ctx, esv)
}
