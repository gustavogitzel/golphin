package eventbus

import "context"

// EventDispatcher dispatches a DispatchedEvent. Implementations decide how to
// deliver the event (in-memory, messaging, ...).
type EventDispatcher interface {
	Dispatch(ctx context.Context, event DispatchedEvent) error
}
