package commandbus

import "context"

// CommandDispatcher dispatches a DispatchedCommand. Implementations decide how
// to execute the command (in-memory, messaging, ...).
type CommandDispatcher interface {
	Dispatch(ctx context.Context, command DispatchedCommand) error
	DispatchAndReturn(ctx context.Context, command DispatchedCommand) (any, error)
}
