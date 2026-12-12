package eventbus

import (
	"errors"
	"fmt"
)

// ErrUnexpectedEvent occurs when a typed handler receives an event of the wrong type.
var ErrUnexpectedEvent = errors.New("unexpected event type")

// EventDispatcherNotFoundError occurs when no dispatcher matches an event.
type EventDispatcherNotFoundError struct {
	EventType string
}

func (e EventDispatcherNotFoundError) Error() string {
	return fmt.Sprintf("event dispatcher not found for event type %q", e.EventType)
}

// EventHandlerNotFoundError occurs when no handler matches an event type.
type EventHandlerNotFoundError struct {
	EventType string
}

func (e EventHandlerNotFoundError) Error() string {
	return fmt.Sprintf("event handler not found for event type %q", e.EventType)
}
