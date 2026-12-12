package memory

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/querybus"
)

type stubHandler struct {
	handled []testQuery
	result  any
	err     error
}

func (h *stubHandler) Handle(_ context.Context, query testQuery) (any, error) {
	h.handled = append(h.handled, query)
	return h.result, h.err
}

func newTestBus(opts ...BusOption) (querybus.QueryBus, *stubHandler, error) {
	handler := &stubHandler{result: "ok"}
	all := append([]BusOption{WithHandler[testQuery](handler)}, opts...)
	bus, err := NewQueryBus(all...)
	return bus, handler, err
}

func TestNewQueryBusDispatch(t *testing.T) {
	bus, handler, err := newTestBus()
	if err != nil {
		t.Fatalf("NewQueryBus: %v", err)
	}

	if err := bus.Dispatch(context.Background(), newTestQuery()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(handler.handled) != 1 {
		t.Fatalf("handler called %d times, want 1", len(handler.handled))
	}
}

func TestNewQueryBusDispatchAndReturn(t *testing.T) {
	bus, _, err := newTestBus()
	if err != nil {
		t.Fatalf("NewQueryBus: %v", err)
	}

	got, err := bus.DispatchAndReturn(context.Background(), newTestQuery())
	if err != nil {
		t.Fatalf("DispatchAndReturn: %v", err)
	}
	if got != "ok" {
		t.Fatalf("DispatchAndReturn = %v, want ok", got)
	}
}

func TestNewQueryBusPropagatesError(t *testing.T) {
	bus, err := NewQueryBus(WithHandler[testQuery](&stubHandler{err: errors.New("boom")}))
	if err != nil {
		t.Fatalf("NewQueryBus: %v", err)
	}

	err = bus.Dispatch(context.Background(), newTestQuery())
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected handler error to propagate, got %v", err)
	}
}

func TestNewQueryBusDuplicateHandler(t *testing.T) {
	if _, err := NewQueryBus(
		WithHandler[testQuery](&stubHandler{}),
		WithHandler[testQuery](&stubHandler{}),
	); err == nil {
		t.Fatal("duplicate handler must fail")
	}
}

func TestNewQueryBusWithMiddleware(t *testing.T) {
	var handlerCalls int
	handlerMW := func(next querybus.HandleFunc) querybus.HandleFunc {
		return func(ctx context.Context, q querybus.HandledQuery) (any, error) {
			handlerCalls++
			return next(ctx, q)
		}
	}
	var dispatchCalls int
	dispatchMW := func(next querybus.DispatchFunc) querybus.DispatchFunc {
		return func(ctx context.Context, q querybus.DispatchedQuery) (any, error) {
			dispatchCalls++
			return next(ctx, q)
		}
	}

	bus, err := NewQueryBus(
		WithHandler[testQuery](&stubHandler{result: "ok"}),
		WithHandlerMiddleware(handlerMW),
		WithDispatcherMiddleware(dispatchMW),
	)
	if err != nil {
		t.Fatalf("NewQueryBus: %v", err)
	}

	if err := bus.Dispatch(context.Background(), newTestQuery()); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if handlerCalls != 1 {
		t.Fatalf("handler middleware calls = %d, want 1", handlerCalls)
	}
	if dispatchCalls != 1 {
		t.Fatalf("dispatcher middleware calls = %d, want 1", dispatchCalls)
	}
}
