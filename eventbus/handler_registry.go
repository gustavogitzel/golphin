package eventbus

import (
	"context"
	"reflect"

	"golang.org/x/sync/errgroup"

	"github.com/gustavogitzel/golphin"
)

// EventHandlerRegistry routes events to handlers.
type EventHandlerRegistry interface {
	Handle(ctx context.Context, event HandledEvent) error
}

// eventHandlerRegistry resolves the handlers for an event and runs them
// concurrently. The first error wins; the remaining handlers still run.
type eventHandlerRegistry struct {
	handlers    map[reflect.Type][]EventHandler
	middlewares []HandlerMiddleware
}

// HandlerOption configures an eventHandlerRegistry.
type HandlerOption func(*handlerRegistryConfig) error

type handlerRegistryConfig struct {
	handlers    map[reflect.Type][]EventHandler
	middlewares []HandlerMiddleware
}

// WithHandler registers a handler for an event type (multiple handlers per type
// are allowed and run concurrently).
func WithHandler[E golphin.Event](h EventHandler) HandlerOption {
	return func(c *handlerRegistryConfig) error {
		c.handlers[reflect.TypeFor[E]()] = append(c.handlers[reflect.TypeFor[E]()], h)
		return nil
	}
}

// WithHandlers registers the same handler under multiple event types.
func WithHandlers(h EventHandler, eventTypes ...reflect.Type) HandlerOption {
	return func(c *handlerRegistryConfig) error {
		for _, t := range eventTypes {
			c.handlers[t] = append(c.handlers[t], h)
		}
		return nil
	}
}

// WithHandlerMiddleware adds handler middlewares.
func WithHandlerMiddleware(ds ...HandlerMiddleware) HandlerOption {
	return func(c *handlerRegistryConfig) error {
		c.middlewares = append(c.middlewares, ds...)
		return nil
	}
}

// NewEventHandlerRegistry builds the registry.
func NewEventHandlerRegistry(opts ...HandlerOption) (EventHandlerRegistry, error) {
	cfg := &handlerRegistryConfig{handlers: map[reflect.Type][]EventHandler{}}
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, err
		}
	}
	return &eventHandlerRegistry{
		handlers:    cfg.handlers,
		middlewares: cfg.middlewares,
	}, nil
}

// Handle resolves the handlers for the event type and runs them concurrently.
func (r *eventHandlerRegistry) Handle(ctx context.Context, event HandledEvent) error {
	t := reflect.TypeOf(event.Dispatched.Event)
	handlers, ok := r.handlers[t]
	if !ok || len(handlers) == 0 {
		return EventHandlerNotFoundError{EventType: t.String()}
	}

	var g errgroup.Group
	for _, handler := range handlers {
		handler := handler
		g.Go(func() error {
			execution := HandleFunc(func(ctx context.Context, e HandledEvent) error {
				return handler.Handle(ctx, e.Dispatched.Event)
			})
			for i := len(r.middlewares) - 1; i >= 0; i-- {
				execution = r.middlewares[i](execution)
			}
			return execution(ctx, event)
		})
	}
	return g.Wait()
}
