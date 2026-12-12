package eventbus

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestDispatcherRegistryDispatchByAggregateType(t *testing.T) {
	dispatcher := &stubDispatcher{}
	registry, err := NewEventDispatcherRegistry(
		newStubRegistry(),
		WithDispatcherForAggregate("order", dispatcher),
	)
	if err != nil {
		t.Fatalf("NewEventDispatcherRegistry: %v", err)
	}

	event := newTestEvent(testAggregateID("1"))
	if err := registry.Dispatch(context.Background(), event); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
	if got := reflect.TypeOf(dispatcher.dispatched[0].Event).String(); got != reflect.TypeOf(testEvent{}).String() {
		t.Fatalf("dispatched event type = %q, want %q", got, reflect.TypeOf(testEvent{}).String())
	}
	if got := dispatcher.dispatched[0].AggregateKey.AggregateType; got != "order" {
		t.Fatalf("dispatched aggregate type = %q, want %q", got, "order")
	}
}

func TestDispatcherRegistryDispatchByEventType(t *testing.T) {
	eventDispatcher := &stubDispatcher{}
	aggregateDispatcher := &stubDispatcher{}
	registry, err := NewEventDispatcherRegistry(
		newStubRegistry(),
		WithDispatcherForEvent(reflect.TypeOf(testEvent{}).String(), eventDispatcher),
		WithDispatcherForAggregate("order", aggregateDispatcher),
	)
	if err != nil {
		t.Fatalf("NewEventDispatcherRegistry: %v", err)
	}

	if err := registry.Dispatch(context.Background(), newTestEvent(testAggregateID("1"))); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(eventDispatcher.dispatched) != 1 {
		t.Fatalf("event dispatcher called %d times, want 1", len(eventDispatcher.dispatched))
	}
	if len(aggregateDispatcher.dispatched) != 0 {
		t.Fatalf("aggregate dispatcher should not be called, got %d", len(aggregateDispatcher.dispatched))
	}
}

func TestDispatcherRegistryDispatchDefault(t *testing.T) {
	dispatcher := &stubDispatcher{}
	registry, err := NewEventDispatcherRegistry(
		newStubRegistry(),
		WithDefaultDispatcher(dispatcher),
	)
	if err != nil {
		t.Fatalf("NewEventDispatcherRegistry: %v", err)
	}

	if err := registry.Dispatch(context.Background(), newTestEvent(testAggregateID("1"))); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("default dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestDispatcherRegistryNotFound(t *testing.T) {
	registry, err := NewEventDispatcherRegistry(newStubRegistry())
	if err != nil {
		t.Fatalf("NewEventDispatcherRegistry: %v", err)
	}

	err = registry.Dispatch(context.Background(), newTestEvent(testAggregateID("1")))
	if err == nil {
		t.Fatal("Dispatch without dispatcher must fail")
	}
	var notFound EventDispatcherNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected EventDispatcherNotFoundError, got %v", err)
	}
}

func TestDispatcherRegistryMiddleware(t *testing.T) {
	dispatcher := &stubDispatcher{}
	var calls int
	middleware := DispatchMiddleware(func(next DispatchFunc) DispatchFunc {
		return func(ctx context.Context, e DispatchedEvent) error {
			calls++
			return next(ctx, e)
		}
	})
	registry, _ := NewEventDispatcherRegistry(
		newStubRegistry(),
		WithDefaultDispatcher(dispatcher),
		WithDispatcherMiddleware(middleware, middleware),
	)

	if err := registry.Dispatch(context.Background(), newTestEvent(testAggregateID("1"))); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if calls != 2 {
		t.Fatalf("middleware calls = %d, want 2", calls)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestDispatcherRegistryDuplicateEventType(t *testing.T) {
	_, err := NewEventDispatcherRegistry(
		newStubRegistry(),
		WithDispatcherForEvent(reflect.TypeOf(testEvent{}).String(), &stubDispatcher{}),
		WithDispatcherForEvent(reflect.TypeOf(testEvent{}).String(), &stubDispatcher{}),
	)
	if err == nil {
		t.Fatal("duplicate event dispatcher must fail")
	}
}

func TestDispatcherRegistryDuplicateAggregateType(t *testing.T) {
	_, err := NewEventDispatcherRegistry(
		newStubRegistry(),
		WithDispatcherForAggregate("order", &stubDispatcher{}),
		WithDispatcherForAggregate("order", &stubDispatcher{}),
	)
	if err == nil {
		t.Fatal("duplicate aggregate dispatcher must fail")
	}
}

func TestDispatcherRegistryValidation(t *testing.T) {
	_, err := NewEventDispatcherRegistry(
		newStubRegistry(), // only has "order"
		WithDispatcherForAggregate("unknown", &stubDispatcher{}),
	)
	if err == nil {
		t.Fatal("building registry with unknown aggregate type must fail")
	}
}

func TestEventBusDelegates(t *testing.T) {
	dispatcher := &stubDispatcher{}
	registry, _ := NewEventDispatcherRegistry(
		newStubRegistry(),
		WithDefaultDispatcher(dispatcher),
	)
	bus := NewEventBus(registry)

	if err := bus.Dispatch(context.Background(), newTestEvent(testAggregateID("1"))); err != nil {
		t.Fatalf("EventBus.Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestAggregateRegistryErrorPropagates(t *testing.T) {
	stub := newStubRegistry()
	stub.err = errors.New("boom")
	registry, _ := NewEventDispatcherRegistry(stub, WithDefaultDispatcher(&stubDispatcher{}))

	err := registry.Dispatch(context.Background(), newTestEvent(testAggregateID("1")))
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected registry error to propagate, got %v", err)
	}
}
