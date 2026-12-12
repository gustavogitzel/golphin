package memory

import (
	"github.com/gustavogitzel/golphin/querybus"
)

// BusOption configures the assembly of an in-memory QueryBus.
type BusOption func(*busConfig) error

type busConfig struct {
	handlerOptions        []querybus.HandlerOption
	handlerMiddlewares    []querybus.HandlerMiddleware
	dispatcherMiddlewares []querybus.DispatchMiddleware
}

// WithHandler registers a handler for a query type.
func WithHandler[Q querybus.Query](h querybus.Handler[Q]) BusOption {
	return func(c *busConfig) error {
		c.handlerOptions = append(c.handlerOptions, querybus.WithHandler[Q](h))
		return nil
	}
}

// WithHandlerMiddleware adds handler middlewares.
func WithHandlerMiddleware(ds ...querybus.HandlerMiddleware) BusOption {
	return func(c *busConfig) error {
		c.handlerMiddlewares = append(c.handlerMiddlewares, ds...)
		return nil
	}
}

// WithDispatcherMiddleware adds dispatcher middlewares.
func WithDispatcherMiddleware(ds ...querybus.DispatchMiddleware) BusOption {
	return func(c *busConfig) error {
		c.dispatcherMiddlewares = append(c.dispatcherMiddlewares, ds...)
		return nil
	}
}

// NewQueryBus assembles a QueryBus backed by an in-memory dispatcher, wiring
// handler registry, dispatcher and registries end-to-end.
// It is the ergonomic entry point for the common case (in-process execution).
// For a custom dispatcher, use the querybus constructors directly or a
// dedicated facade.
func NewQueryBus(opts ...BusOption) (querybus.QueryBus, error) {
	cfg := &busConfig{}
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, err
		}
	}

	handlerOptions := append([]querybus.HandlerOption(nil), cfg.handlerOptions...)
	if len(cfg.handlerMiddlewares) > 0 {
		handlerOptions = append(handlerOptions, querybus.WithHandlerMiddleware(cfg.handlerMiddlewares...))
	}
	handlerRegistry, err := querybus.NewQueryHandlerRegistry(handlerOptions...)
	if err != nil {
		return nil, err
	}

	dispatcher := NewInMemoryQueryDispatcher(handlerRegistry)

	dispatcherOptions := []querybus.DispatcherOption{
		querybus.WithDefaultDispatcher(dispatcher),
	}
	if len(cfg.dispatcherMiddlewares) > 0 {
		dispatcherOptions = append(dispatcherOptions, querybus.WithDispatcherMiddleware(cfg.dispatcherMiddlewares...))
	}
	dispatcherRegistry, err := querybus.NewQueryDispatcherRegistry(dispatcherOptions...)
	if err != nil {
		return nil, err
	}

	return querybus.NewQueryBus(dispatcherRegistry), nil
}
