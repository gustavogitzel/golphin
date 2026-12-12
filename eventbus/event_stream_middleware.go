package eventbus

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// EventStreamDispatchFunc executes an event stream dispatcher.
type EventStreamDispatchFunc[ID golphin.AggregateID, E golphin.Event] func(ctx context.Context, eventStreamVersion DispatchedEventStreamVersion[ID, E]) error

// EventStreamDispatcherMiddleware wraps event stream dispatcher execution
// (middleware). The first registered middleware is the outermost.
type EventStreamDispatcherMiddleware[ID golphin.AggregateID, E golphin.Event] func(next EventStreamDispatchFunc[ID, E]) EventStreamDispatchFunc[ID, E]

// EventStreamHandleFunc executes an event stream handler.
type EventStreamHandleFunc[ID golphin.AggregateID, E golphin.Event] func(ctx context.Context, eventStreamVersion HandledEventStreamVersion[ID, E]) error

// EventStreamHandlerMiddleware wraps event stream handler execution
// (middleware). The first registered middleware is the outermost.
type EventStreamHandlerMiddleware[ID golphin.AggregateID, E golphin.Event] func(next EventStreamHandleFunc[ID, E]) EventStreamHandleFunc[ID, E]
