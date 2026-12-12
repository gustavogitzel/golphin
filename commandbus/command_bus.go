// Package commandbus is the CQRS write side: it dispatches commands to type-safe
// handlers through a registry, with middleware and decorator extension points.
package commandbus

import "context"

// CommandBus dispatches commands to their handlers.
type CommandBus interface {
	Dispatch(ctx context.Context, command Command) error
	DispatchAndReturn(ctx context.Context, command Command) (any, error)
}

// commandBus delegates dispatching to a CommandDispatcherRegistry.
type commandBus struct {
	dispatcherRegistry CommandDispatcherRegistry
}

// NewCommandBus builds a CommandBus backed by the given dispatcher registry.
func NewCommandBus(dispatcherRegistry CommandDispatcherRegistry) CommandBus {
	return &commandBus{dispatcherRegistry: dispatcherRegistry}
}

func (b *commandBus) Dispatch(ctx context.Context, command Command) error {
	return b.dispatcherRegistry.Dispatch(ctx, command)
}

func (b *commandBus) DispatchAndReturn(ctx context.Context, command Command) (any, error) {
	return b.dispatcherRegistry.DispatchAndReturn(ctx, command)
}
