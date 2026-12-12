package snapshotbus

import (
	"context"
	"errors"
	"testing"
)

func TestSnapshotDispatcherRegistryDispatchByAggregateType(t *testing.T) {
	dispatcher := &stubDispatcher{}
	registry, err := NewSnapshotDispatcherRegistry(
		newStubRegistry(),
		WithSnapshotDispatcherForAggregate("order", dispatcher),
	)
	if err != nil {
		t.Fatalf("NewSnapshotDispatcherRegistry: %v", err)
	}

	if err := registry.Dispatch(context.Background(), newTestSnapshot(3)); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
	if got := dispatcher.dispatched[0].AggregateKey.AggregateType; got != "order" {
		t.Fatalf("dispatched aggregate type = %q, want order", got)
	}
	if got := dispatcher.dispatched[0].Snapshot.Version; got != 3 {
		t.Fatalf("dispatched version = %d, want 3", got)
	}
}

func TestSnapshotDispatcherRegistryDispatchDefault(t *testing.T) {
	dispatcher := &stubDispatcher{}
	registry, err := NewSnapshotDispatcherRegistry(
		newStubRegistry(),
		WithDefaultSnapshotDispatcher(dispatcher),
	)
	if err != nil {
		t.Fatalf("NewSnapshotDispatcherRegistry: %v", err)
	}

	if err := registry.Dispatch(context.Background(), newTestSnapshot(3)); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("default dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestSnapshotDispatcherRegistryNotFound(t *testing.T) {
	registry, err := NewSnapshotDispatcherRegistry[testAggregateID, testRoot](newStubRegistry())
	if err != nil {
		t.Fatalf("NewSnapshotDispatcherRegistry: %v", err)
	}

	err = registry.Dispatch(context.Background(), newTestSnapshot(3))
	if err == nil {
		t.Fatal("dispatch without dispatcher must fail")
	}
	var notFound SnapshotDispatcherNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected SnapshotDispatcherNotFoundError, got %v", err)
	}
}

func TestSnapshotDispatcherRegistryMiddleware(t *testing.T) {
	dispatcher := &stubDispatcher{}
	var calls int
	middleware := SnapshotDispatcherMiddleware[testAggregateID, testRoot](func(next SnapshotDispatchFunc[testAggregateID, testRoot]) SnapshotDispatchFunc[testAggregateID, testRoot] {
		return func(ctx context.Context, s DispatchedSnapshot[testAggregateID, testRoot]) error {
			calls++
			return next(ctx, s)
		}
	})
	registry, _ := NewSnapshotDispatcherRegistry(
		newStubRegistry(),
		WithDefaultSnapshotDispatcher(dispatcher),
		WithSnapshotDispatcherMiddleware(middleware, middleware),
	)

	if err := registry.Dispatch(context.Background(), newTestSnapshot(3)); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if calls != 2 {
		t.Fatalf("middleware calls = %d, want 2", calls)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestSnapshotDispatcherRegistryDuplicateAggregateType(t *testing.T) {
	_, err := NewSnapshotDispatcherRegistry(
		newStubRegistry(),
		WithSnapshotDispatcherForAggregate("order", &stubDispatcher{}),
		WithSnapshotDispatcherForAggregate("order", &stubDispatcher{}),
	)
	if err == nil {
		t.Fatal("duplicate aggregate dispatcher must fail")
	}
}

func TestSnapshotDispatcherRegistryValidation(t *testing.T) {
	_, err := NewSnapshotDispatcherRegistry(
		newStubRegistry(),
		WithSnapshotDispatcherForAggregate("unknown", &stubDispatcher{}),
	)
	if err == nil {
		t.Fatal("building registry with unknown aggregate type must fail")
	}
}

func TestSnapshotBusDelegates(t *testing.T) {
	dispatcher := &stubDispatcher{}
	registry, _ := NewSnapshotDispatcherRegistry(
		newStubRegistry(),
		WithDefaultSnapshotDispatcher(dispatcher),
	)
	bus := NewSnapshotBus(registry)

	if err := bus.Dispatch(context.Background(), newTestSnapshot(3)); err != nil {
		t.Fatalf("SnapshotBus.Dispatch: %v", err)
	}
	if len(dispatcher.dispatched) != 1 {
		t.Fatalf("dispatcher called %d times, want 1", len(dispatcher.dispatched))
	}
}

func TestSnapshotDispatcherRegistryErrorPropagates(t *testing.T) {
	stub := newStubRegistry()
	stub.err = errors.New("boom")
	registry, _ := NewSnapshotDispatcherRegistry(
		stub,
		WithDefaultSnapshotDispatcher(&stubDispatcher{}),
	)

	err := registry.Dispatch(context.Background(), newTestSnapshot(3))
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected registry error to propagate, got %v", err)
	}
}

func TestSnapshotErrorMessages(t *testing.T) {
	if got := (SnapshotDispatcherNotFoundError{AggregateType: "order"}).Error(); got != `snapshot dispatcher not found for aggregate "order"` {
		t.Fatalf("Error() = %q", got)
	}
	if got := (SnapshotHandlerNotFoundError{AggregateType: "order"}).Error(); got != `snapshot handler not found for aggregate "order"` {
		t.Fatalf("Error() = %q", got)
	}
}
