package memory

import (
	"github.com/gustavogitzel/golphin/commandbus"
)

// BusOption configures the assembly of an in-memory CommandBus.
type BusOption func(*busConfig) error

type busConfig struct {
	handlerOptions        []commandbus.HandlerOption
	handlerMiddlewares    []commandbus.HandlerMiddleware
	dispatcherMiddlewares []commandbus.DispatchMiddleware
}

// WithHandler registers a handler for a command type.
func WithHandler[C commandbus.Command](h commandbus.Handler[C]) BusOption {
	return func(c *busConfig) error {
		c.handlerOptions = append(c.handlerOptions, commandbus.WithHandler[C](h))
		return nil
	}
}

// WithHandlerMiddleware adds handler middlewares.
func WithHandlerMiddleware(ds ...commandbus.HandlerMiddleware) BusOption {
	return func(c *busConfig) error {
		c.handlerMiddlewares = append(c.handlerMiddlewares, ds...)
		return nil
	}
}

// WithDispatcherMiddleware adds dispatcher middlewares.
func WithDispatcherMiddleware(ds ...commandbus.DispatchMiddleware) BusOption {
	return func(c *busConfig) error {
		c.dispatcherMiddlewares = append(c.dispatcherMiddlewares, ds...)
		return nil
	}
}

// NewCommandBus assembles a CommandBus backed by an in-memory dispatcher,
// wiring handler registry, dispatcher and registries end-to-end.
// It is the ergonomic entry point for the common case (in-process execution).
// For a custom dispatcher (e.g. messaging), use the commandbus constructors
// directly or a dedicated facade.
func NewCommandBus(aggregateRegistry commandbus.AggregateRegistry, opts ...BusOption) (commandbus.CommandBus, error) {
	cfg := &busConfig{}
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, err
		}
	}

	handlerOptions := append([]commandbus.HandlerOption(nil), cfg.handlerOptions...)
	if len(cfg.handlerMiddlewares) > 0 {
		handlerOptions = append(handlerOptions, commandbus.WithHandlerMiddleware(cfg.handlerMiddlewares...))
	}
	handlerRegistry, err := commandbus.NewCommandHandlerRegistry(handlerOptions...)
	if err != nil {
		return nil, err
	}

	dispatcher := NewInMemoryCommandDispatcher(handlerRegistry)

	dispatcherOptions := []commandbus.DispatcherOption{
		commandbus.WithDefaultDispatcher(dispatcher),
	}
	if len(cfg.dispatcherMiddlewares) > 0 {
		dispatcherOptions = append(dispatcherOptions, commandbus.WithDispatcherMiddleware(cfg.dispatcherMiddlewares...))
	}
	dispatcherRegistry, err := commandbus.NewCommandDispatcherRegistry(aggregateRegistry, dispatcherOptions...)
	if err != nil {
		return nil, err
	}

	return commandbus.NewCommandBus(dispatcherRegistry), nil
}
