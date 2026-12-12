package snapshotbus

import (
	"context"
	"reflect"

	"golang.org/x/sync/errgroup"

	"github.com/gustavogitzel/golphin"
)

// SnapshotHandlerRegistry routes snapshots to handlers.
type SnapshotHandlerRegistry[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] interface {
	Handle(ctx context.Context, snapshot HandledSnapshot[ID, A]) error
}

// snapshotHandlerRegistry resolves the handlers for a snapshot and runs
// them concurrently. The first error wins; the remaining handlers still run.
// Routing uses the aggregate root type (reflect.TypeOf(Root)), so external
// snapshots route correctly.
type snapshotHandlerRegistry[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	handlers    map[reflect.Type][]SnapshotHandler[ID, A]
	defaults    []SnapshotHandler[ID, A]
	middlewares []SnapshotHandlerMiddleware[ID, A]
}

// SnapshotHandlerOption configures a snapshotHandlerRegistry.
type SnapshotHandlerOption[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] func(*snapshotHandlerRegistryConfig[ID, A]) error

type snapshotHandlerRegistryConfig[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	handlers    map[reflect.Type][]SnapshotHandler[ID, A]
	defaults    []SnapshotHandler[ID, A]
	middlewares []SnapshotHandlerMiddleware[ID, A]
}

// WithSnapshotHandler registers a handler for an aggregate root type (multiple
// handlers per type are allowed and run concurrently).
func WithSnapshotHandler[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](h SnapshotHandler[ID, A]) SnapshotHandlerOption[ID, A] {
	return func(c *snapshotHandlerRegistryConfig[ID, A]) error {
		t := reflect.TypeFor[A]()
		c.handlers[t] = append(c.handlers[t], h)
		return nil
	}
}

// WithDefaultSnapshotHandler registers a handler that matches any aggregate
// type.
func WithDefaultSnapshotHandler[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](h SnapshotHandler[ID, A]) SnapshotHandlerOption[ID, A] {
	return func(c *snapshotHandlerRegistryConfig[ID, A]) error {
		c.defaults = append(c.defaults, h)
		return nil
	}
}

// WithSnapshotHandlerMiddleware adds snapshot handler middlewares.
func WithSnapshotHandlerMiddleware[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ds ...SnapshotHandlerMiddleware[ID, A]) SnapshotHandlerOption[ID, A] {
	return func(c *snapshotHandlerRegistryConfig[ID, A]) error {
		c.middlewares = append(c.middlewares, ds...)
		return nil
	}
}

// NewSnapshotHandlerRegistry builds the registry.
func NewSnapshotHandlerRegistry[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](opts ...SnapshotHandlerOption[ID, A]) (SnapshotHandlerRegistry[ID, A], error) {
	cfg := &snapshotHandlerRegistryConfig[ID, A]{handlers: map[reflect.Type][]SnapshotHandler[ID, A]{}}
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, err
		}
	}
	return &snapshotHandlerRegistry[ID, A]{
		handlers:    cfg.handlers,
		defaults:    cfg.defaults,
		middlewares: cfg.middlewares,
	}, nil
}

// Handle resolves the handlers for the aggregate root type and runs them
// concurrently.
func (r *snapshotHandlerRegistry[ID, A]) Handle(ctx context.Context, snapshot HandledSnapshot[ID, A]) error {
	rootType := reflect.TypeOf(snapshot.Dispatched.Snapshot.Root)

	var handlers []SnapshotHandler[ID, A]
	handlers = append(handlers, r.handlers[rootType]...)
	handlers = append(handlers, r.defaults...)
	if len(handlers) == 0 {
		return SnapshotHandlerNotFoundError{AggregateType: rootType.String()}
	}

	var g errgroup.Group
	for _, handler := range handlers {
		handler := handler
		g.Go(func() error {
			execution := SnapshotHandleFunc[ID, A](func(ctx context.Context, s HandledSnapshot[ID, A]) error {
				return handler.Handle(ctx, s.Dispatched.Snapshot)
			})
			for i := len(r.middlewares) - 1; i >= 0; i-- {
				execution = r.middlewares[i](execution)
			}
			return execution(ctx, snapshot)
		})
	}
	return g.Wait()
}
