package memory

import (
	"reflect"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
)

// BusOption configures the assembly of an in-memory EventBus.
type BusOption func(*busConfig) error

type busConfig struct {
	handlerOptions        []eventbus.HandlerOption
	handlerMiddlewares    []eventbus.HandlerMiddleware
	dispatcherMiddlewares []eventbus.DispatchMiddleware
}

// WithHandler registers a handler for an event type.
func WithHandler[E golphin.Event](h eventbus.EventHandler) BusOption {
	return func(c *busConfig) error {
		c.handlerOptions = append(c.handlerOptions, eventbus.WithHandler[E](h))
		return nil
	}
}

// WithHandlers registers the same handler under multiple event types.
func WithHandlers(h eventbus.EventHandler, eventTypes ...reflect.Type) BusOption {
	return func(c *busConfig) error {
		c.handlerOptions = append(c.handlerOptions, eventbus.WithHandlers(h, eventTypes...))
		return nil
	}
}

// WithHandlerMiddleware adds handler middlewares.
func WithHandlerMiddleware(ds ...eventbus.HandlerMiddleware) BusOption {
	return func(c *busConfig) error {
		c.handlerMiddlewares = append(c.handlerMiddlewares, ds...)
		return nil
	}
}

// WithDispatcherMiddleware adds dispatcher middlewares.
func WithDispatcherMiddleware(ds ...eventbus.DispatchMiddleware) BusOption {
	return func(c *busConfig) error {
		c.dispatcherMiddlewares = append(c.dispatcherMiddlewares, ds...)
		return nil
	}
}

// NewEventBus assembles an EventBus backed by an in-memory dispatcher, wiring
// handler registry, dispatcher and registries end-to-end.
// It is the ergonomic entry point for the common case (in-process fan-out).
// For a custom dispatcher (e.g. messaging), use the eventbus constructors
// directly or a dedicated facade.
func NewEventBus(aggregateRegistry eventbus.AggregateRegistry, opts ...BusOption) (eventbus.EventBus, error) {
	cfg := &busConfig{}
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, err
		}
	}

	handlerOptions := append([]eventbus.HandlerOption(nil), cfg.handlerOptions...)
	if len(cfg.handlerMiddlewares) > 0 {
		handlerOptions = append(handlerOptions, eventbus.WithHandlerMiddleware(cfg.handlerMiddlewares...))
	}
	handlerRegistry, err := eventbus.NewEventHandlerRegistry(handlerOptions...)
	if err != nil {
		return nil, err
	}

	dispatcher := NewInMemoryEventDispatcher(handlerRegistry)

	dispatcherOptions := []eventbus.DispatcherOption{
		eventbus.WithDefaultDispatcher(dispatcher),
	}
	if len(cfg.dispatcherMiddlewares) > 0 {
		dispatcherOptions = append(dispatcherOptions, eventbus.WithDispatcherMiddleware(cfg.dispatcherMiddlewares...))
	}
	dispatcherRegistry, err := eventbus.NewEventDispatcherRegistry(aggregateRegistry, dispatcherOptions...)
	if err != nil {
		return nil, err
	}

	return eventbus.NewEventBus(dispatcherRegistry), nil
}
