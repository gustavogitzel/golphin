package querybus

import (
	"context"
	"fmt"
	"reflect"
)

// QueryHandlerRegistry routes queries to handlers.
type QueryHandlerRegistry interface {
	Handle(ctx context.Context, query HandledQuery) (any, error)
}

// queryHandlerRegistry resolves the handler for a query.
type queryHandlerRegistry struct {
	handlers    map[reflect.Type]QueryHandler
	middlewares []HandlerMiddleware
}

// HandlerOption configures a queryHandlerRegistry.
type HandlerOption func(*handlerRegistryConfig) error

type handlerRegistryConfig struct {
	handlers    map[reflect.Type]QueryHandler
	middlewares []HandlerMiddleware
}

// WithHandler registers a handler for a query type.
func WithHandler[Q Query](h Handler[Q]) HandlerOption {
	return func(c *handlerRegistryConfig) error {
		t := reflect.TypeFor[Q]()
		if _, ok := c.handlers[t]; ok {
			return fmt.Errorf("query type %q already has a handler", t)
		}
		c.handlers[t] = AsHandler(h)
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

// NewQueryHandlerRegistry builds the registry.
func NewQueryHandlerRegistry(opts ...HandlerOption) (QueryHandlerRegistry, error) {
	cfg := &handlerRegistryConfig{handlers: map[reflect.Type]QueryHandler{}}
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, err
		}
	}
	return &queryHandlerRegistry{
		handlers:    cfg.handlers,
		middlewares: cfg.middlewares,
	}, nil
}

func (r *queryHandlerRegistry) Handle(ctx context.Context, query HandledQuery) (any, error) {
	t := reflect.TypeOf(query.Dispatched.Query)
	handler, ok := r.handlers[t]
	if !ok {
		return nil, QueryHandlerNotFoundError{QueryType: t.String()}
	}
	execution := HandleFunc(func(ctx context.Context, q HandledQuery) (any, error) {
		return handler.Handle(ctx, q.Dispatched.Query)
	})
	for i := len(r.middlewares) - 1; i >= 0; i-- {
		execution = r.middlewares[i](execution)
	}
	return execution(ctx, query)
}
