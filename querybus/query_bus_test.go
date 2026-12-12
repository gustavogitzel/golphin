package querybus

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestDispatcherRegistryDispatchByQueryType(t *testing.T) {
	dispatcher := &stubDispatcher{}
	registry, err := NewQueryDispatcherRegistry(
		WithDispatcherForQuery(reflect.TypeOf(testQuery{}).String(), dispatcher),
	)
	if err != nil {
		t.Fatalf("NewQueryDispatcherRegistry: %v", err)
	}

	if err := registry.Dispatch(context.Background(), newTestQuery()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
	if got := reflect.TypeOf(dispatcher.dispatched[0].Query).String(); got != reflect.TypeOf(testQuery{}).String() {
		t.Fatalf("dispatched query type = %q, want %q", got, reflect.TypeOf(testQuery{}).String())
	}
}

func TestDispatcherRegistryDispatchDefault(t *testing.T) {
	dispatcher := &stubDispatcher{}
	registry, err := NewQueryDispatcherRegistry(
		WithDefaultDispatcher(dispatcher),
	)
	if err != nil {
		t.Fatalf("NewQueryDispatcherRegistry: %v", err)
	}

	if err := registry.Dispatch(context.Background(), newTestQuery()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("default dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestDispatcherRegistryDispatchByQueryTypePrecedence(t *testing.T) {
	queryDispatcher := &stubDispatcher{}
	defaultDispatcher := &stubDispatcher{}
	registry, err := NewQueryDispatcherRegistry(
		WithDispatcherForQuery(reflect.TypeOf(testQuery{}).String(), queryDispatcher),
		WithDefaultDispatcher(defaultDispatcher),
	)
	if err != nil {
		t.Fatalf("NewQueryDispatcherRegistry: %v", err)
	}

	if err := registry.Dispatch(context.Background(), newTestQuery()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(queryDispatcher.dispatched) != 1 {
		t.Fatalf("query dispatcher called %d times, want 1", len(queryDispatcher.dispatched))
	}
	if len(defaultDispatcher.dispatched) != 0 {
		t.Fatalf("default dispatcher should not be called, got %d", len(defaultDispatcher.dispatched))
	}
}

func TestDispatcherRegistryNotFound(t *testing.T) {
	registry, err := NewQueryDispatcherRegistry()
	if err != nil {
		t.Fatalf("NewQueryDispatcherRegistry: %v", err)
	}

	err = registry.Dispatch(context.Background(), newTestQuery())
	if err == nil {
		t.Fatal("Dispatch without dispatcher must fail")
	}
	var notFound QueryDispatcherNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected QueryDispatcherNotFoundError, got %v", err)
	}
}

func TestDispatcherRegistryDispatchAndReturn(t *testing.T) {
	dispatcher := &stubDispatcher{result: "result-42"}
	registry, _ := NewQueryDispatcherRegistry(
		WithDefaultDispatcher(dispatcher),
	)

	got, err := registry.DispatchAndReturn(context.Background(), newTestQuery())
	if err != nil {
		t.Fatalf("DispatchAndReturn: %v", err)
	}
	if got != "result-42" {
		t.Fatalf("DispatchAndReturn = %v, want result-42", got)
	}
}

func TestDispatcherRegistryMiddleware(t *testing.T) {
	dispatcher := &stubDispatcher{}
	middleware := &countingDispatcherMiddleware{}
	registry, _ := NewQueryDispatcherRegistry(
		WithDefaultDispatcher(dispatcher),
		WithDispatcherMiddleware(middleware.Wrap, middleware.Wrap),
	)

	if err := registry.Dispatch(context.Background(), newTestQuery()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if middleware.calls != 2 {
		t.Fatalf("middleware calls = %d, want 2", middleware.calls)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestDispatcherRegistryDuplicate(t *testing.T) {
	if _, err := NewQueryDispatcherRegistry(
		WithDispatcherForQuery(reflect.TypeOf(testQuery{}).String(), &stubDispatcher{}),
		WithDispatcherForQuery(reflect.TypeOf(testQuery{}).String(), &stubDispatcher{}),
	); err == nil {
		t.Fatal("duplicate dispatcher must fail")
	}
}

func TestQueryBusDelegates(t *testing.T) {
	dispatcher := &stubDispatcher{}
	registry, _ := NewQueryDispatcherRegistry(
		WithDefaultDispatcher(dispatcher),
	)
	bus := NewQueryBus(registry)

	if err := bus.Dispatch(context.Background(), newTestQuery()); err != nil {
		t.Fatalf("QueryBus.Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}
