package memory

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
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
	handled []golphin.Event
	err     error
}

func (h *stubHandler) Handle(_ context.Context, event golphin.Event) error {
	h.handled = append(h.handled, event)
	return h.err
}

func newTestBus(opts ...BusOption) (eventbus.EventBus, *stubHandler, error) {
	registry := &stubAggregateRegistry{
		metadataByName: map[string]golphin.AggregateMetadata{"order": {Name: "order", IDType: reflect.TypeOf(testAggregateID(""))}},
	}
	handler := &stubHandler{}
	all := append([]BusOption{WithHandler[testEvent](handler)}, opts...)
	bus, err := NewEventBus(registry, all...)
	return bus, handler, err
}

func TestNewEventBusDispatch(t *testing.T) {
	bus, handler, err := newTestBus()
	if err != nil {
		t.Fatalf("NewEventBus: %v", err)
	}

	if err := bus.Dispatch(context.Background(), newTestEvent()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(handler.handled) != 1 {
		t.Fatalf("handler called %d times, want 1", len(handler.handled))
	}
}

func TestNewEventBusFanOut(t *testing.T) {
	registry := &stubAggregateRegistry{
		metadataByName: map[string]golphin.AggregateMetadata{"order": {Name: "order", IDType: reflect.TypeOf(testAggregateID(""))}},
	}
	var mu sync.Mutex
	var handled int
	mk := func() eventbus.EventHandler {
		return eventbus.EventHandlerFunc(func(_ context.Context, _ golphin.Event) error {
			mu.Lock()
			handled++
			mu.Unlock()
			return nil
		})
	}
	bus, err := NewEventBus(registry,
		WithHandler[testEvent](mk()),
		WithHandler[testEvent](mk()),
	)
	if err != nil {
		t.Fatalf("NewEventBus: %v", err)
	}

	if err := bus.Dispatch(context.Background(), newTestEvent()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if handled != 2 {
		t.Fatalf("handlers ran %d times, want 2", handled)
	}
}

func TestNewEventBusWithHandlers(t *testing.T) {
	registry := &stubAggregateRegistry{
		metadataByName: map[string]golphin.AggregateMetadata{"order": {Name: "order", IDType: reflect.TypeOf(testAggregateID(""))}},
	}
	handler := &stubHandler{}
	bus, err := NewEventBus(registry, WithHandlers(handler, reflect.TypeOf(testEvent{}), reflect.TypeOf(testEvent2{})))
	if err != nil {
		t.Fatalf("NewEventBus: %v", err)
	}

	created := newTestEvent()
	if err := bus.Dispatch(context.Background(), created); err != nil {
		t.Fatalf("Dispatch(testEvent): %v", err)
	}
	updated := testEvent2{testEvent: newTestEvent()}
	if err := bus.Dispatch(context.Background(), updated); err != nil {
		t.Fatalf("Dispatch(testEvent2): %v", err)
	}
	if len(handler.handled) != 2 {
		t.Fatalf("handler called %d times, want 2", len(handler.handled))
	}
}

func TestNewEventBusPropagatesError(t *testing.T) {
	registry := &stubAggregateRegistry{
		metadataByName: map[string]golphin.AggregateMetadata{"order": {Name: "order", IDType: reflect.TypeOf(testAggregateID(""))}},
	}
	bus, err := NewEventBus(registry, WithHandler[testEvent](&stubHandler{err: errors.New("boom")}))
	if err != nil {
		t.Fatalf("NewEventBus: %v", err)
	}

	err = bus.Dispatch(context.Background(), newTestEvent())
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected handler error to propagate, got %v", err)
	}
}

func TestNewEventBusWithMiddleware(t *testing.T) {
	registry := &stubAggregateRegistry{
		metadataByName: map[string]golphin.AggregateMetadata{"order": {Name: "order", IDType: reflect.TypeOf(testAggregateID(""))}},
	}

	var handlerCalls int
	handlerMW := func(next eventbus.HandleFunc) eventbus.HandleFunc {
		return func(ctx context.Context, e eventbus.HandledEvent) error {
			handlerCalls++
			return next(ctx, e)
		}
	}
	var dispatchCalls int
	dispatchMW := func(next eventbus.DispatchFunc) eventbus.DispatchFunc {
		return func(ctx context.Context, e eventbus.DispatchedEvent) error {
			dispatchCalls++
			return next(ctx, e)
		}
	}

	bus, err := NewEventBus(
		registry,
		WithHandler[testEvent](&stubHandler{}),
		WithHandlerMiddleware(handlerMW),
		WithDispatcherMiddleware(dispatchMW),
	)
	if err != nil {
		t.Fatalf("NewEventBus: %v", err)
	}

	if err := bus.Dispatch(context.Background(), newTestEvent()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if handlerCalls != 1 {
		t.Fatalf("handler middleware calls = %d, want 1", handlerCalls)
	}
	if dispatchCalls != 1 {
		t.Fatalf("dispatcher middleware calls = %d, want 1", dispatchCalls)
	}
}
