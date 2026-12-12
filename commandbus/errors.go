package commandbus

import (
	"errors"
	"fmt"
)

// ErrUnexpectedCommand occurs when a typed handler receives a command of the wrong type.
var ErrUnexpectedCommand = errors.New("unexpected command type")

// CommandDispatcherNotFoundError occurs when no dispatcher matches a command's aggregate.
type CommandDispatcherNotFoundError struct {
	AggregateType string
}

func (e CommandDispatcherNotFoundError) Error() string {
	return fmt.Sprintf("command dispatcher not found for aggregate type %q", e.AggregateType)
}

// CommandHandlerNotFoundError occurs when no handler matches a command type.
type CommandHandlerNotFoundError struct {
	CommandType string
}

func (e CommandHandlerNotFoundError) Error() string {
	return fmt.Sprintf("command handler not found for command type %q", e.CommandType)
}
