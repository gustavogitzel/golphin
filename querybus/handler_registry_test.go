package querybus

import (
	"context"
	"errors"
	"testing"
	"time"
)

func handledQuery() HandledQuery {
	return HandledQuery{
		Dispatched: DispatchedQuery{
			Query:        newTestQuery(),
			DispatchedOn: time.Now(),
		},
		HandledOn: time.Now(),
	}
}

func TestHandlerRegistryHandle(t *testing.T) {
	handler := &stubHandler{result: "ok"}
	registry, err := NewQueryHandlerRegistry(WithHandler[testQuery](handler))
	if err != nil {
		t.Fatalf("NewQueryHandlerRegistry: %v", err)
	}

	got, err := registry.Handle(context.Background(), handledQuery())
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if got != "ok" {
		t.Fatalf("Handle = %v, want ok", got)
	}
	if len(handler.handled) != 1 {
		t.Fatalf("handler called %d times, want 1", len(handler.handled))
	}
}

func TestHandlerRegistryNotFound(t *testing.T) {
	registry, _ := NewQueryHandlerRegistry()

	_, err := registry.Handle(context.Background(), handledQuery())
	if err == nil {
		t.Fatal("Handle without handler must fail")
	}
	var notFound QueryHandlerNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected QueryHandlerNotFoundError, got %v", err)
	}
}

func TestHandlerRegistryMiddleware(t *testing.T) {
	handler := &stubHandler{}
	middleware := &countingHandlerMiddleware{}
	registry, _ := NewQueryHandlerRegistry(
		WithHandler[testQuery](handler),
		WithHandlerMiddleware(middleware.Wrap),
	)

	if _, err := registry.Handle(context.Background(), handledQuery()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if middleware.calls != 1 {
		t.Fatalf("middleware calls = %d, want 1", middleware.calls)
	}
}

func TestHandlerRegistryDuplicate(t *testing.T) {
	if _, err := NewQueryHandlerRegistry(
		WithHandler[testQuery](&stubHandler{}),
		WithHandler[testQuery](&stubHandler{}),
	); err == nil {
		t.Fatal("duplicate handler must fail")
	}
}

// findOrderQuery is a distinct query type for the typed handler test.
type findOrderQuery struct {
	testQuery
}

type findOrderHandler struct {
	handled []findOrderQuery
}

func (h *findOrderHandler) Handle(_ context.Context, query findOrderQuery) (any, error) {
	h.handled = append(h.handled, query)
	return "found", nil
}

func TestAsHandler(t *testing.T) {
	h := &findOrderHandler{}
	adapted := AsHandler[findOrderQuery](h)

	query := findOrderQuery{testQuery: newTestQuery()}
	got, err := adapted.Handle(context.Background(), query)
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if got != "found" {
		t.Fatalf("Handle = %v, want found", got)
	}
	if len(h.handled) != 1 {
		t.Fatalf("typed handler called %d times, want 1", len(h.handled))
	}
}

func TestAsHandlerWrongType(t *testing.T) {
	adapted := AsHandler[findOrderQuery](&findOrderHandler{})

	_, err := adapted.Handle(context.Background(), newTestQuery())
	if err == nil {
		t.Fatal("AsHandler with wrong query type must fail")
	}
	if !errors.Is(err, ErrUnexpectedQuery) {
		t.Fatalf("expected ErrUnexpectedQuery, got %v", err)
	}
}
