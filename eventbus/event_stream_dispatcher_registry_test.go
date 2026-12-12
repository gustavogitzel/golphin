package eventbus

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestStreamDispatcherRegistryDispatchByAggregateType(t *testing.T) {
	dispatcher := &stubStreamDispatcher[testAggregateID, testEvent]{}
	registry, err := NewEventStreamDispatcherRegistry(
		newStubRegistry(),
		WithStreamDispatcherForAggregate("order", dispatcher),
	)
	if err != nil {
		t.Fatalf("NewEventStreamDispatcherRegistry: %v", err)
	}

	esv := newTestEventStreamVersion()
	if err := registry.Dispatch(context.Background(), esv); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
	if got := reflect.TypeOf(dispatcher.dispatched[0].EventStreamVersion.Events[0]).String(); got != reflect.TypeOf(testEvent{}).String() {
		t.Fatalf("dispatched event type = %q, want %q", got, reflect.TypeOf(testEvent{}).String())
	}
	if got := dispatcher.dispatched[0].AggregateKey.AggregateType; got != "order" {
		t.Fatalf("dispatched aggregate type = %q, want %q", got, "order")
	}
}

func TestStreamDispatcherRegistryDispatchDefault(t *testing.T) {
	dispatcher := &stubStreamDispatcher[testAggregateID, testEvent]{}
	registry, err := NewEventStreamDispatcherRegistry(
		newStubRegistry(),
		WithDefaultStreamDispatcher(dispatcher),
	)
	if err != nil {
		t.Fatalf("NewEventStreamDispatcherRegistry: %v", err)
	}

	if err := registry.Dispatch(context.Background(), newTestEventStreamVersion()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("default dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestStreamDispatcherRegistryNotFound(t *testing.T) {
	registry, err := NewEventStreamDispatcherRegistry[testAggregateID, testEvent](newStubRegistry())
	if err != nil {
		t.Fatalf("NewEventStreamDispatcherRegistry: %v", err)
	}

	err = registry.Dispatch(context.Background(), newTestEventStreamVersion())
	if err == nil {
		t.Fatal("Dispatch without dispatcher must fail")
	}
	var notFound EventStreamDispatcherNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected EventStreamDispatcherNotFoundError, got %v", err)
	}
}

func TestStreamDispatcherRegistryMiddleware(t *testing.T) {
	dispatcher := &stubStreamDispatcher[testAggregateID, testEvent]{}
	var calls int
	middleware := EventStreamDispatcherMiddleware[testAggregateID, testEvent](func(next EventStreamDispatchFunc[testAggregateID, testEvent]) EventStreamDispatchFunc[testAggregateID, testEvent] {
		return func(ctx context.Context, esv DispatchedEventStreamVersion[testAggregateID, testEvent]) error {
			calls++
			return next(ctx, esv)
		}
	})
	registry, _ := NewEventStreamDispatcherRegistry(
		newStubRegistry(),
		WithDefaultStreamDispatcher(dispatcher),
		WithStreamDispatcherMiddleware(middleware, middleware),
	)

	if err := registry.Dispatch(context.Background(), newTestEventStreamVersion()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if calls != 2 {
		t.Fatalf("middleware calls = %d, want 2", calls)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestStreamDispatcherRegistryDuplicateAggregateType(t *testing.T) {
	_, err := NewEventStreamDispatcherRegistry(
		newStubRegistry(),
		WithStreamDispatcherForAggregate("order", &stubStreamDispatcher[testAggregateID, testEvent]{}),
		WithStreamDispatcherForAggregate("order", &stubStreamDispatcher[testAggregateID, testEvent]{}),
	)
	if err == nil {
		t.Fatal("duplicate aggregate stream dispatcher must fail")
	}
}

func TestStreamDispatcherRegistryValidation(t *testing.T) {
	_, err := NewEventStreamDispatcherRegistry(
		newStubRegistry(), // only has "order"
		WithStreamDispatcherForAggregate("unknown", &stubStreamDispatcher[testAggregateID, testEvent]{}),
	)
	if err == nil {
		t.Fatal("building registry with unknown aggregate type must fail")
	}
}

func TestEventStreamBusDelegates(t *testing.T) {
	dispatcher := &stubStreamDispatcher[testAggregateID, testEvent]{}
	registry, _ := NewEventStreamDispatcherRegistry(
		newStubRegistry(),
		WithDefaultStreamDispatcher(dispatcher),
	)
	bus := NewEventStreamBus(registry)

	if err := bus.Dispatch(context.Background(), newTestEventStreamVersion()); err != nil {
		t.Fatalf("EventStreamBus.Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestStreamDispatcherRegistryErrorPropagates(t *testing.T) {
	stub := newStubRegistry()
	stub.err = errors.New("boom")
	registry, _ := NewEventStreamDispatcherRegistry(
		stub,
		WithDefaultStreamDispatcher(&stubStreamDispatcher[testAggregateID, testEvent]{}),
	)

	err := registry.Dispatch(context.Background(), newTestEventStreamVersion())
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected registry error to propagate, got %v", err)
	}
}
