package commandbus

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestDispatcherRegistryDispatchByAggregateType(t *testing.T) {
	dispatcher := &stubDispatcher{}
	registry, err := NewCommandDispatcherRegistry(
		newStubRegistry(),
		WithDispatcherForAggregate("order", dispatcher),
	)
	if err != nil {
		t.Fatalf("NewCommandDispatcherRegistry: %v", err)
	}

	cmd := newTestCommand(testAggregateID("1"))
	if err := registry.Dispatch(context.Background(), cmd); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
	if got := reflect.TypeOf(dispatcher.dispatched[0].Command).String(); got != reflect.TypeOf(testCommand{}).String() {
		t.Fatalf("dispatched command type = %q, want %q", got, reflect.TypeOf(testCommand{}).String())
	}
	if got := dispatcher.dispatched[0].AggregateMetadata.Name; got != "order" {
		t.Fatalf("dispatched metadata name = %q, want %q", got, "order")
	}
}

func TestDispatcherRegistryDispatchByCommandType(t *testing.T) {
	commandDispatcher := &stubDispatcher{}
	aggregateDispatcher := &stubDispatcher{}
	registry, err := NewCommandDispatcherRegistry(
		newStubRegistry(),
		WithDispatcherForCommand(reflect.TypeOf(testCommand{}).String(), commandDispatcher),
		WithDispatcherForAggregate("order", aggregateDispatcher),
	)
	if err != nil {
		t.Fatalf("NewCommandDispatcherRegistry: %v", err)
	}

	if err := registry.Dispatch(context.Background(), newTestCommand(testAggregateID("1"))); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(commandDispatcher.dispatched) != 1 {
		t.Fatalf("command dispatcher called %d times, want 1", len(commandDispatcher.dispatched))
	}
	if len(aggregateDispatcher.dispatched) != 0 {
		t.Fatalf("aggregate dispatcher should not be called, got %d", len(aggregateDispatcher.dispatched))
	}
}

func TestDispatcherRegistryDispatchDefault(t *testing.T) {
	dispatcher := &stubDispatcher{}
	registry, err := NewCommandDispatcherRegistry(
		newStubRegistry(),
		WithDefaultDispatcher(dispatcher),
	)
	if err != nil {
		t.Fatalf("NewCommandDispatcherRegistry: %v", err)
	}

	if err := registry.Dispatch(context.Background(), newTestCommand(testAggregateID("1"))); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("default dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestDispatcherRegistryNotFound(t *testing.T) {
	registry, err := NewCommandDispatcherRegistry(newStubRegistry())
	if err != nil {
		t.Fatalf("NewCommandDispatcherRegistry: %v", err)
	}

	err = registry.Dispatch(context.Background(), newTestCommand(testAggregateID("1")))
	if err == nil {
		t.Fatal("Dispatch without dispatcher must fail")
	}
	var notFound CommandDispatcherNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected CommandDispatcherNotFoundError, got %v", err)
	}
}

func TestDispatcherRegistryDispatchAndReturn(t *testing.T) {
	dispatcher := &stubDispatcher{result: "result-42"}
	registry, _ := NewCommandDispatcherRegistry(
		newStubRegistry(),
		WithDefaultDispatcher(dispatcher),
	)

	got, err := registry.DispatchAndReturn(context.Background(), newTestCommand(testAggregateID("1")))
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
	registry, _ := NewCommandDispatcherRegistry(
		newStubRegistry(),
		WithDefaultDispatcher(dispatcher),
		WithDispatcherMiddleware(middleware.Wrap, middleware.Wrap),
	)

	if err := registry.Dispatch(context.Background(), newTestCommand(testAggregateID("1"))); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if middleware.calls != 2 {
		t.Fatalf("middleware calls = %d, want 2", middleware.calls)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestDispatcherRegistryValidation(t *testing.T) {
	_, err := NewCommandDispatcherRegistry(
		newStubRegistry(), // only has "order"
		WithDispatcherForAggregate("unknown", &stubDispatcher{}),
	)
	if err == nil {
		t.Fatal("building registry with unknown aggregate type must fail")
	}
}

func TestCommandBusDelegates(t *testing.T) {
	dispatcher := &stubDispatcher{}
	registry, _ := NewCommandDispatcherRegistry(
		newStubRegistry(),
		WithDefaultDispatcher(dispatcher),
	)
	bus := NewCommandBus(registry)

	if err := bus.Dispatch(context.Background(), newTestCommand(testAggregateID("1"))); err != nil {
		t.Fatalf("CommandBus.Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestAggregateRegistryErrorPropagates(t *testing.T) {
	stub := newStubRegistry()
	stub.err = errors.New("boom")
	registry, _ := NewCommandDispatcherRegistry(stub, WithDefaultDispatcher(&stubDispatcher{}))

	err := registry.Dispatch(context.Background(), newTestCommand(testAggregateID("1")))
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected registry error to propagate, got %v", err)
	}
}
