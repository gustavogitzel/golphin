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

func handledEvent(event golphin.Event) HandledEvent {
	return HandledEvent{
		Dispatched: DispatchedEvent{
			Event:        event,
			DispatchedOn: time.Now(),
			AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "1"},
		},
		HandledOn: time.Now(),
	}
}

func TestHandlerRegistryHandle(t *testing.T) {
	handler := &stubHandler{}
	registry, err := NewEventHandlerRegistry(WithHandler[testEvent](handler))
	if err != nil {
		t.Fatalf("NewEventHandlerRegistry: %v", err)
	}

	if err := registry.Handle(context.Background(), handledEvent(newTestEvent(testAggregateID("1")))); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(handler.handled) != 1 {
		t.Fatalf("handler called %d times, want 1", len(handler.handled))
	}
}

func TestHandlerRegistryNotFound(t *testing.T) {
	registry, _ := NewEventHandlerRegistry()

	err := registry.Handle(context.Background(), handledEvent(newTestEvent(testAggregateID("1"))))
	if err == nil {
		t.Fatal("Handle without handler must fail")
	}
	var notFound EventHandlerNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected EventHandlerNotFoundError, got %v", err)
	}
}

func TestHandlerRegistryFanOut(t *testing.T) {
	var mu sync.Mutex
	var handled []golphin.Event
	mk := func() EventHandler {
		return EventHandlerFunc(func(_ context.Context, e golphin.Event) error {
			mu.Lock()
			handled = append(handled, e)
			mu.Unlock()
			return nil
		})
	}

	registry, err := NewEventHandlerRegistry(
		WithHandler[testEvent](mk()),
		WithHandler[testEvent](mk()),
	)
	if err != nil {
		t.Fatalf("NewEventHandlerRegistry: %v", err)
	}

	if err := registry.Handle(context.Background(), handledEvent(newTestEvent(testAggregateID("1")))); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(handled) != 2 {
		t.Fatalf("handlers ran %d times, want 2", len(handled))
	}
}

func TestHandlerRegistryFirstErrorWinsAndContinues(t *testing.T) {
	boom := errors.New("boom")
	var handled sync.WaitGroup
	handled.Add(2)

	failing := EventHandlerFunc(func(_ context.Context, _ golphin.Event) error {
		handled.Done()
		return boom
	})
	ok := EventHandlerFunc(func(_ context.Context, _ golphin.Event) error {
		handled.Done()
		return nil
	})

	registry, _ := NewEventHandlerRegistry(
		WithHandler[testEvent](failing),
		WithHandler[testEvent](ok),
	)

	err := registry.Handle(context.Background(), handledEvent(newTestEvent(testAggregateID("1"))))
	if !errors.Is(err, boom) {
		t.Fatalf("expected boom, got %v", err)
	}
	// Both handlers must still run.
	done := make(chan struct{})
	go func() { handled.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("both handlers must run even when one fails")
	}
}

func TestHandlerRegistryMiddleware(t *testing.T) {
	var calls int
	middleware := HandlerMiddleware(func(next HandleFunc) HandleFunc {
		return func(ctx context.Context, e HandledEvent) error {
			calls++
			return next(ctx, e)
		}
	})
	registry, _ := NewEventHandlerRegistry(
		WithHandler[testEvent](&stubHandler{}),
		WithHandlerMiddleware(middleware),
	)

	if err := registry.Handle(context.Background(), handledEvent(newTestEvent(testAggregateID("1")))); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if calls != 1 {
		t.Fatalf("middleware calls = %d, want 1", calls)
	}
}

func TestWithHandlers(t *testing.T) {
	handler := &stubHandler{}
	registry, err := NewEventHandlerRegistry(
		WithHandlers(handler, reflect.TypeOf(testEvent{}), reflect.TypeOf(orderCreatedEvent{})),
	)
	if err != nil {
		t.Fatalf("NewEventHandlerRegistry: %v", err)
	}

	for _, event := range []golphin.Event{
		newTestEvent(testAggregateID("1")),
		orderCreatedEvent{testEvent: newTestEvent(testAggregateID("1"))},
	} {
		if err := registry.Handle(context.Background(), handledEvent(event)); err != nil {
			t.Fatalf("Handle: %v", err)
		}
	}
	if len(handler.handled) != 2 {
		t.Fatalf("handler called %d times, want 2", len(handler.handled))
	}
}

// orderEvent is a sealed-family interface: any event that implements it plus the
// marker method can be handled by AsHandler[orderEvent].
type orderEvent interface {
	golphin.Event
	isOrderEvent()
}

type orderCreatedEvent struct {
	testEvent
}

func (orderCreatedEvent) isOrderEvent() {}

type orderEventHandler struct {
	handled []orderEvent
}

func (h *orderEventHandler) Handle(_ context.Context, event orderEvent) error {
	h.handled = append(h.handled, event)
	return nil
}

func TestAsHandler(t *testing.T) {
	h := &orderEventHandler{}
	adapted := AsHandler[orderEvent](h)

	event := orderCreatedEvent{testEvent: newTestEvent(testAggregateID("1"))}
	if err := adapted.Handle(context.Background(), event); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(h.handled) != 1 {
		t.Fatalf("typed handler called %d times, want 1", len(h.handled))
	}
}

func TestAsHandlerWrongType(t *testing.T) {
	adapted := AsHandler[orderEvent](&orderEventHandler{})

	err := adapted.Handle(context.Background(), newTestEvent(testAggregateID("1")))
	if err == nil {
		t.Fatal("AsHandler with wrong event type must fail")
	}
	if !errors.Is(err, ErrUnexpectedEvent) {
		t.Fatalf("expected ErrUnexpectedEvent, got %v", err)
	}
}
