package memory

import (
	"context"

	"github.com/gustavogitzel/golphin/commandbus"
)

// InMemoryCommandDispatcher executes commands in-process by delegating to a
// CommandHandlerRegistry.
// It is the concrete CommandDispatcher for local execution. It wraps the
// DispatchedCommand into a HandledCommand (setting HandledOn) and delegates to
// the handler registry.
type InMemoryCommandDispatcher struct {
	commandHandlerRegistry commandbus.CommandHandlerRegistry
}

// NewInMemoryCommandDispatcher builds an in-memory dispatcher backed by the
// given handler registry.
func NewInMemoryCommandDispatcher(commandHandlerRegistry commandbus.CommandHandlerRegistry) *InMemoryCommandDispatcher {
	return &InMemoryCommandDispatcher{commandHandlerRegistry: commandHandlerRegistry}
}

// Dispatch executes the command and discards its result.
func (d *InMemoryCommandDispatcher) Dispatch(ctx context.Context, command commandbus.DispatchedCommand) error {
	_, err := d.DispatchAndReturn(ctx, command)
	return err
}

// DispatchAndReturn executes the command and returns its result.
func (d *InMemoryCommandDispatcher) DispatchAndReturn(ctx context.Context, command commandbus.DispatchedCommand) (any, error) {
	return d.commandHandlerRegistry.Handle(ctx, command.Handled())
}

// Compile-time interface compliance.
var _ commandbus.CommandDispatcher = (*InMemoryCommandDispatcher)(nil)
