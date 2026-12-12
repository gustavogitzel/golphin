package eventbus

import (
	"context"
	"reflect"

	"golang.org/x/sync/errgroup"

	"github.com/gustavogitzel/golphin"
)

// EventStreamHandlerRegistry routes event stream versions to handlers.
type EventStreamHandlerRegistry[ID golphin.AggregateID, E golphin.Event] interface {
	Handle(ctx context.Context, eventStreamVersion HandledEventStreamVersion[ID, E]) error
}

// eventStreamHandlerRegistry resolves the handlers for an event stream
// version and runs them concurrently. The first error wins; the remaining
// handlers still run.
type eventStreamHandlerRegistry[ID golphin.AggregateID, E golphin.Event] struct {
	handlers    map[reflect.Type][]EventStreamHandler[ID, E]
	defaults    []EventStreamHandler[ID, E]
	middlewares []EventStreamHandlerMiddleware[ID, E]
}

// StreamHandlerOption configures an eventStreamHandlerRegistry.
type StreamHandlerOption[ID golphin.AggregateID, E golphin.Event] func(*streamHandlerRegistryConfig[ID, E]) error

type streamHandlerRegistryConfig[ID golphin.AggregateID, E golphin.Event] struct {
	handlers    map[reflect.Type][]EventStreamHandler[ID, E]
	defaults    []EventStreamHandler[ID, E]
	middlewares []EventStreamHandlerMiddleware[ID, E]
}

// WithStreamHandler registers a handler for the concrete event type of the
// first event in the stream (multiple handlers per type are allowed and run
// concurrently).
func WithStreamHandler[ID golphin.AggregateID, E golphin.Event](eventType reflect.Type, h EventStreamHandler[ID, E]) StreamHandlerOption[ID, E] {
	return func(c *streamHandlerRegistryConfig[ID, E]) error {
		c.handlers[eventType] = append(c.handlers[eventType], h)
		return nil
	}
}

// WithDefaultStreamHandler registers a handler that matches any event type.
func WithDefaultStreamHandler[ID golphin.AggregateID, E golphin.Event](h EventStreamHandler[ID, E]) StreamHandlerOption[ID, E] {
	return func(c *streamHandlerRegistryConfig[ID, E]) error {
		c.defaults = append(c.defaults, h)
		return nil
	}
}

// WithStreamHandlerMiddleware adds stream handler middlewares.
func WithStreamHandlerMiddleware[ID golphin.AggregateID, E golphin.Event](ds ...EventStreamHandlerMiddleware[ID, E]) StreamHandlerOption[ID, E] {
	return func(c *streamHandlerRegistryConfig[ID, E]) error {
		c.middlewares = append(c.middlewares, ds...)
		return nil
	}
}

// NewEventStreamHandlerRegistry builds the registry.
func NewEventStreamHandlerRegistry[ID golphin.AggregateID, E golphin.Event](opts ...StreamHandlerOption[ID, E]) (EventStreamHandlerRegistry[ID, E], error) {
	cfg := &streamHandlerRegistryConfig[ID, E]{handlers: map[reflect.Type][]EventStreamHandler[ID, E]{}}
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, err
		}
	}
	return &eventStreamHandlerRegistry[ID, E]{
		handlers:    cfg.handlers,
		defaults:    cfg.defaults,
		middlewares: cfg.middlewares,
	}, nil
}

// Handle resolves the handlers for the event type and runs them concurrently.
func (r *eventStreamHandlerRegistry[ID, E]) Handle(ctx context.Context, eventStreamVersion HandledEventStreamVersion[ID, E]) error {
	if len(eventStreamVersion.Dispatched.EventStreamVersion.Events) == 0 {
		return nil
	}
	eventType := reflect.TypeOf(eventStreamVersion.Dispatched.EventStreamVersion.Events[0])

	var handlers []EventStreamHandler[ID, E]
	handlers = append(handlers, r.handlers[eventType]...)
	handlers = append(handlers, r.defaults...)
	if len(handlers) == 0 {
		return EventStreamHandlerNotFoundError{EventType: eventType.String()}
	}

	var g errgroup.Group
	for _, handler := range handlers {
		handler := handler
		g.Go(func() error {
			execution := EventStreamHandleFunc[ID, E](func(ctx context.Context, esv HandledEventStreamVersion[ID, E]) error {
				return handler.Handle(ctx, esv.Dispatched.EventStreamVersion)
			})
			for i := len(r.middlewares) - 1; i >= 0; i-- {
				execution = r.middlewares[i](execution)
			}
			return execution(ctx, eventStreamVersion)
		})
	}
	return g.Wait()
}
