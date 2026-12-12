package commandbus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
)

func handledCommand() HandledCommand {
	cmd := newTestCommand(testAggregateID("1"))
	return HandledCommand{
		Dispatched: DispatchedCommand{
			Command:           cmd,
			DispatchedOn:      time.Now(),
			AggregateMetadata: golphin.AggregateMetadata{Name: "order"},
		},
		HandledOn: time.Now(),
	}
}

func TestHandlerRegistryHandle(t *testing.T) {
	handler := &stubHandler{result: "ok"}
	registry, err := NewCommandHandlerRegistry(WithHandler[testCommand](handler))
	if err != nil {
		t.Fatalf("NewCommandHandlerRegistry: %v", err)
	}

	got, err := registry.Handle(context.Background(), handledCommand())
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
	registry, _ := NewCommandHandlerRegistry()

	_, err := registry.Handle(context.Background(), handledCommand())
	if err == nil {
		t.Fatal("Handle without handler must fail")
	}
	var notFound CommandHandlerNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected CommandHandlerNotFoundError, got %v", err)
	}
}

func TestHandlerRegistryMiddleware(t *testing.T) {
	handler := &stubHandler{}
	middleware := &countingHandlerMiddleware{}
	registry, _ := NewCommandHandlerRegistry(
		WithHandler[testCommand](handler),
		WithHandlerMiddleware(middleware.Wrap),
	)

	if _, err := registry.Handle(context.Background(), handledCommand()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if middleware.calls != 1 {
		t.Fatalf("middleware calls = %d, want 1", middleware.calls)
	}
}

func TestHandlerRegistryDuplicate(t *testing.T) {
	if _, err := NewCommandHandlerRegistry(
		WithHandler[testCommand](&stubHandler{}),
		WithHandler[testCommand](&stubHandler{}),
	); err == nil {
		t.Fatal("duplicate handler must fail")
	}
}

// createOrderCommand is a distinct command type for the typed handler test.
type createOrderCommand struct {
	testCommand
}

type createOrderHandler struct {
	handled []createOrderCommand
}

func (h *createOrderHandler) Handle(_ context.Context, command createOrderCommand) (any, error) {
	h.handled = append(h.handled, command)
	return "created", nil
}

func TestAsHandler(t *testing.T) {
	h := &createOrderHandler{}
	adapted := AsHandler[createOrderCommand](h)

	cmd := createOrderCommand{testCommand: newTestCommand(testAggregateID("1"))}
	got, err := adapted.Handle(context.Background(), cmd)
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if got != "created" {
		t.Fatalf("Handle = %v, want created", got)
	}
	if len(h.handled) != 1 {
		t.Fatalf("typed handler called %d times, want 1", len(h.handled))
	}
}

func TestAsHandlerWrongType(t *testing.T) {
	adapted := AsHandler[createOrderCommand](&createOrderHandler{})

	_, err := adapted.Handle(context.Background(), newTestCommand(testAggregateID("1")))
	if err == nil {
		t.Fatal("AsHandler with wrong command type must fail")
	}
	if !errors.Is(err, ErrUnexpectedCommand) {
		t.Fatalf("expected ErrUnexpectedCommand, got %v", err)
	}
}
