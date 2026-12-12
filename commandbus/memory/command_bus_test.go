package memory

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
)

type stubAggregateRegistry struct {
	metadataByName map[string]golphin.AggregateMetadata
}

func (r *stubAggregateRegistry) FindByName(name string) (golphin.AggregateMetadata, error) {
	if m, ok := r.metadataByName[name]; ok {
		return m, nil
	}
	return golphin.AggregateMetadata{}, golphin.AggregateMetadataNotFoundError{Name: name}
}

func (r *stubAggregateRegistry) FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error) {
	return r.FindByName("order")
}

type stubHandler struct {
	handled []testCommand
	result  any
	err     error
}

func (h *stubHandler) Handle(_ context.Context, command testCommand) (any, error) {
	h.handled = append(h.handled, command)
	return h.result, h.err
}

func newTestBus(opts ...BusOption) (commandbus.CommandBus, *stubHandler, error) {
	registry := &stubAggregateRegistry{
		metadataByName: map[string]golphin.AggregateMetadata{"order": {Name: "order"}},
	}
	handler := &stubHandler{result: "ok"}
	all := append([]BusOption{WithHandler[testCommand](handler)}, opts...)
	bus, err := NewCommandBus(registry, all...)
	return bus, handler, err
}

func TestNewCommandBusDispatch(t *testing.T) {
	bus, handler, err := newTestBus()
	if err != nil {
		t.Fatalf("NewCommandBus: %v", err)
	}

	if err := bus.Dispatch(context.Background(), newTestCommand()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(handler.handled) != 1 {
		t.Fatalf("handler called %d times, want 1", len(handler.handled))
	}
}

func TestNewCommandBusDispatchAndReturn(t *testing.T) {
	bus, _, err := newTestBus()
	if err != nil {
		t.Fatalf("NewCommandBus: %v", err)
	}

	got, err := bus.DispatchAndReturn(context.Background(), newTestCommand())
	if err != nil {
		t.Fatalf("DispatchAndReturn: %v", err)
	}
	if got != "ok" {
		t.Fatalf("DispatchAndReturn = %v, want ok", got)
	}
}

func TestNewCommandBusPropagatesError(t *testing.T) {
	registry := &stubAggregateRegistry{
		metadataByName: map[string]golphin.AggregateMetadata{"order": {Name: "order"}},
	}
	bus, err := NewCommandBus(registry, WithHandler[testCommand](&stubHandler{err: errors.New("boom")}))
	if err != nil {
		t.Fatalf("NewCommandBus: %v", err)
	}

	err = bus.Dispatch(context.Background(), newTestCommand())
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected handler error to propagate, got %v", err)
	}
}

func TestNewCommandBusDuplicateHandler(t *testing.T) {
	registry := &stubAggregateRegistry{
		metadataByName: map[string]golphin.AggregateMetadata{"order": {Name: "order"}},
	}
	if _, err := NewCommandBus(
		registry,
		WithHandler[testCommand](&stubHandler{}),
		WithHandler[testCommand](&stubHandler{}),
	); err == nil {
		t.Fatal("duplicate handler must fail")
	}
}

func TestNewCommandBusWithMiddleware(t *testing.T) {
	registry := &stubAggregateRegistry{
		metadataByName: map[string]golphin.AggregateMetadata{"order": {Name: "order"}},
	}

	var handlerCalls int
	handlerMW := func(next commandbus.HandleFunc) commandbus.HandleFunc {
		return func(ctx context.Context, c commandbus.HandledCommand) (any, error) {
			handlerCalls++
			return next(ctx, c)
		}
	}
	var dispatchCalls int
	dispatchMW := func(next commandbus.DispatchFunc) commandbus.DispatchFunc {
		return func(ctx context.Context, c commandbus.DispatchedCommand) (any, error) {
			dispatchCalls++
			return next(ctx, c)
		}
	}

	bus, err := NewCommandBus(
		registry,
		WithHandler[testCommand](&stubHandler{result: "ok"}),
		WithHandlerMiddleware(handlerMW),
		WithDispatcherMiddleware(dispatchMW),
	)
	if err != nil {
		t.Fatalf("NewCommandBus: %v", err)
	}

	if err := bus.Dispatch(context.Background(), newTestCommand()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if handlerCalls != 1 {
		t.Fatalf("handler middleware calls = %d, want 1", handlerCalls)
	}
	if dispatchCalls != 1 {
		t.Fatalf("dispatcher middleware calls = %d, want 1", dispatchCalls)
	}
}
