package querybus

import (
	"context"
	"fmt"
	"reflect"
	"time"
)

// QueryDispatcherRegistry routes queries to dispatchers.
type QueryDispatcherRegistry interface {
	Dispatch(ctx context.Context, query Query) error
	DispatchAndReturn(ctx context.Context, query Query) (any, error)
}

// queryDispatcherRegistry resolves the dispatcher for a query.
type queryDispatcherRegistry struct {
	defaultDispatcher      QueryDispatcher
	dispatchersByQueryType map[string]QueryDispatcher
	middlewares            []DispatchMiddleware
}

// DispatcherOption configures a queryDispatcherRegistry.
type DispatcherOption func(*dispatcherRegistryConfig) error

type dispatcherRegistryConfig struct {
	defaultDispatcher      QueryDispatcher
	dispatchersByQueryType map[string]QueryDispatcher
	middlewares            []DispatchMiddleware
}

// WithDefaultDispatcher registers the fallback dispatcher.
func WithDefaultDispatcher(d QueryDispatcher) DispatcherOption {
	return func(c *dispatcherRegistryConfig) error {
		c.defaultDispatcher = d
		return nil
	}
}

// WithDispatcherForQuery registers a dispatcher for a query type name
// (the concrete query type's reflect name, e.g. "order.FindOrderByIdQuery").
func WithDispatcherForQuery(queryType string, d QueryDispatcher) DispatcherOption {
	return func(c *dispatcherRegistryConfig) error {
		if _, ok := c.dispatchersByQueryType[queryType]; ok {
			return fmt.Errorf("query type %q already has a dispatcher", queryType)
		}
		c.dispatchersByQueryType[queryType] = d
		return nil
	}
}

// WithDispatcherMiddleware adds dispatcher middlewares.
func WithDispatcherMiddleware(ds ...DispatchMiddleware) DispatcherOption {
	return func(c *dispatcherRegistryConfig) error {
		c.middlewares = append(c.middlewares, ds...)
		return nil
	}
}

// NewQueryDispatcherRegistry builds the registry.
func NewQueryDispatcherRegistry(opts ...DispatcherOption) (QueryDispatcherRegistry, error) {
	cfg := &dispatcherRegistryConfig{
		dispatchersByQueryType: map[string]QueryDispatcher{},
	}
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, err
		}
	}
	return &queryDispatcherRegistry{
		defaultDispatcher:      cfg.defaultDispatcher,
		dispatchersByQueryType: cfg.dispatchersByQueryType,
		middlewares:            cfg.middlewares,
	}, nil
}

// Dispatch executes the query and discards its result.
func (r *queryDispatcherRegistry) Dispatch(ctx context.Context, query Query) error {
	_, err := r.DispatchAndReturn(ctx, query)
	return err
}

// DispatchAndReturn executes the query and returns its result.
func (r *queryDispatcherRegistry) DispatchAndReturn(ctx context.Context, query Query) (any, error) {
	dispatched, dispatcher, err := r.prepare(query)
	if err != nil {
		return nil, err
	}
	execution := DispatchFunc(func(ctx context.Context, d DispatchedQuery) (any, error) {
		return dispatcher.DispatchAndReturn(ctx, d)
	})
	for i := len(r.middlewares) - 1; i >= 0; i-- {
		execution = r.middlewares[i](execution)
	}
	return execution(ctx, dispatched)
}

func (r *queryDispatcherRegistry) prepare(query Query) (DispatchedQuery, QueryDispatcher, error) {
	dispatcher, err := r.resolve(query)
	if err != nil {
		return DispatchedQuery{}, nil, err
	}
	return DispatchedQuery{
		Query:        query,
		DispatchedOn: time.Now(),
	}, dispatcher, nil
}

// resolve picks the dispatcher by query type, then default.
func (r *queryDispatcherRegistry) resolve(query Query) (QueryDispatcher, error) {
	if d, ok := r.dispatchersByQueryType[reflect.TypeOf(query).String()]; ok {
		return d, nil
	}
	if r.defaultDispatcher != nil {
		return r.defaultDispatcher, nil
	}
	return nil, QueryDispatcherNotFoundError{QueryType: reflect.TypeOf(query).String()}
}
