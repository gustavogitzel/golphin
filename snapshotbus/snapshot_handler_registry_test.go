package snapshotbus

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
)

func TestSnapshotHandlerRegistryHandleByAggregateType(t *testing.T) {
	handler := &stubHandler{}
	registry, err := NewSnapshotHandlerRegistry(
		WithSnapshotHandler[testAggregateID, testRoot](handler),
	)
	if err != nil {
		t.Fatalf("NewSnapshotHandlerRegistry: %v", err)
	}

	snapshot := dispatchedSnapshot(3)
	if err := registry.Handle(context.Background(), snapshot.Handled()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(handler.handled) != 1 {
		t.Fatalf("handler called %d times, want 1", len(handler.handled))
	}
	if got := handler.handled[0].Version; got != 3 {
		t.Fatalf("handled version = %d, want 3", got)
	}
}

func TestSnapshotHandlerRegistryDefaultHandler(t *testing.T) {
	handler := &stubHandler{}
	registry, err := NewSnapshotHandlerRegistry(
		WithDefaultSnapshotHandler(handler),
	)
	if err != nil {
		t.Fatalf("NewSnapshotHandlerRegistry: %v", err)
	}

	if err := registry.Handle(context.Background(), dispatchedSnapshot(3).Handled()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(handler.handled) != 1 {
		t.Fatalf("default handler called %d times, want 1", len(handler.handled))
	}
}

func TestSnapshotHandlerRegistryNotFound(t *testing.T) {
	registry, err := NewSnapshotHandlerRegistry[testAggregateID, testRoot]()
	if err != nil {
		t.Fatalf("NewSnapshotHandlerRegistry: %v", err)
	}

	err = registry.Handle(context.Background(), dispatchedSnapshot(3).Handled())
	if err == nil {
		t.Fatal("handle without handler must fail")
	}
	var notFound SnapshotHandlerNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected SnapshotHandlerNotFoundError, got %v", err)
	}
}

func TestSnapshotHandlerRegistryMultipleHandlers(t *testing.T) {
	h1 := &stubHandler{}
	h2 := &stubHandler{}
	registry, err := NewSnapshotHandlerRegistry(
		WithSnapshotHandler[testAggregateID, testRoot](h1),
		WithSnapshotHandler[testAggregateID, testRoot](h2),
	)
	if err != nil {
		t.Fatalf("NewSnapshotHandlerRegistry: %v", err)
	}

	if err := registry.Handle(context.Background(), dispatchedSnapshot(3).Handled()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(h1.handled) != 1 || len(h2.handled) != 1 {
		t.Fatalf("handlers called %d/%d times, want 1/1", len(h1.handled), len(h2.handled))
	}
}

func TestSnapshotHandlerRegistryMiddleware(t *testing.T) {
	handler := &stubHandler{}
	var calls int
	middleware := SnapshotHandlerMiddleware[testAggregateID, testRoot](func(next SnapshotHandleFunc[testAggregateID, testRoot]) SnapshotHandleFunc[testAggregateID, testRoot] {
		return func(ctx context.Context, s HandledSnapshot[testAggregateID, testRoot]) error {
			calls++
			return next(ctx, s)
		}
	})
	registry, _ := NewSnapshotHandlerRegistry(
		WithSnapshotHandler[testAggregateID, testRoot](handler),
		WithSnapshotHandlerMiddleware(middleware, middleware),
	)

	if err := registry.Handle(context.Background(), dispatchedSnapshot(3).Handled()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if calls != 2 {
		t.Fatalf("middleware calls = %d, want 2", calls)
	}
	if len(handler.handled) != 1 {
		t.Fatalf("handler called %d times, want 1", len(handler.handled))
	}
}

func TestSnapshotHandlerRegistryErrorPropagates(t *testing.T) {
	handler := &stubHandler{err: errors.New("boom")}
	registry, _ := NewSnapshotHandlerRegistry(
		WithSnapshotHandler[testAggregateID, testRoot](handler),
	)

	err := registry.Handle(context.Background(), dispatchedSnapshot(3).Handled())
	if err == nil {
		t.Fatal("expected handler error to propagate")
	}
}

func dispatchedSnapshot(version golphin.Version) DispatchedSnapshot[testAggregateID, testRoot] {
	return DispatchedSnapshot[testAggregateID, testRoot]{
		Snapshot:     newTestSnapshot(version),
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "o1"},
	}
}
