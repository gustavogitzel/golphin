package eventbus

import "fmt"

// EventStreamDispatcherNotFoundError occurs when no stream dispatcher matches an
// aggregate.
type EventStreamDispatcherNotFoundError struct {
	AggregateType string
}

func (e EventStreamDispatcherNotFoundError) Error() string {
	return fmt.Sprintf("event stream dispatcher not found for aggregate %q", e.AggregateType)
}

// EventStreamHandlerNotFoundError occurs when no stream handler matches an event
// type.
type EventStreamHandlerNotFoundError struct {
	EventType string
}

func (e EventStreamHandlerNotFoundError) Error() string {
	return fmt.Sprintf("event stream handler not found for event type %q", e.EventType)
}
