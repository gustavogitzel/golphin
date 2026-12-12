package memory

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
)

type testAggregateID string

func (id testAggregateID) String() string { return string(id) }

type testCommand struct {
	aggregateID golphin.AggregateID
	commandID   commandbus.CommandID
	createdOn   time.Time
	metadata    map[string]string
}

func (c testCommand) AggregateID() golphin.AggregateID { return c.aggregateID }
func (c testCommand) CommandID() commandbus.CommandID  { return c.commandID }
func (c testCommand) CreatedOn() time.Time             { return c.createdOn }
func (c testCommand) Metadata() map[string]string      { return c.metadata }

func newTestCommand() testCommand {
	return testCommand{
		aggregateID: testAggregateID("1"),
		commandID:   commandbus.NewCommandID(),
		createdOn:   time.Now(),
		metadata:    map[string]string{},
	}
}

func dispatchedCommand() commandbus.DispatchedCommand {
	return commandbus.DispatchedCommand{
		Command:           newTestCommand(),
		DispatchedOn:      time.Now(),
		AggregateMetadata: golphin.AggregateMetadata{Name: "order"},
	}
}

type stubHandlerRegistry struct {
	handled []commandbus.HandledCommand
	result  any
	err     error
}

func (r *stubHandlerRegistry) Handle(_ context.Context, command commandbus.HandledCommand) (any, error) {
	r.handled = append(r.handled, command)
	return r.result, r.err
}

func TestInMemoryDispatch(t *testing.T) {
	registry := &stubHandlerRegistry{result: "ok"}
	dispatcher := NewInMemoryCommandDispatcher(registry)

	dispatched := dispatchedCommand()
	if err := dispatcher.Dispatch(context.Background(), dispatched); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(registry.handled) != 1 {
		t.Fatalf("handler called %d times, want 1", len(registry.handled))
	}
	if got := reflect.TypeOf(registry.handled[0].Dispatched.Command).String(); got != reflect.TypeOf(testCommand{}).String() {
		t.Fatalf("handled command type = %q, want %q", got, reflect.TypeOf(testCommand{}).String())
	}
	if registry.handled[0].HandledOn.IsZero() {
		t.Fatal("HandledOn must be set")
	}
}

func TestInMemoryDispatchAndReturn(t *testing.T) {
	registry := &stubHandlerRegistry{result: "result-42"}
	dispatcher := NewInMemoryCommandDispatcher(registry)

	got, err := dispatcher.DispatchAndReturn(context.Background(), dispatchedCommand())
	if err != nil {
		t.Fatalf("DispatchAndReturn: %v", err)
	}
	if got != "result-42" {
		t.Fatalf("DispatchAndReturn = %v, want result-42", got)
	}
}

func TestInMemoryDispatchPropagatesError(t *testing.T) {
	registry := &stubHandlerRegistry{err: errors.New("boom")}
	dispatcher := NewInMemoryCommandDispatcher(registry)

	err := dispatcher.Dispatch(context.Background(), dispatchedCommand())
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected handler error to propagate, got %v", err)
	}
}
