package eventbus

import (
	"context"
	"fmt"
	"time"

	"github.com/gustavogitzel/golphin"
)

// EventStreamDispatcherRegistry routes event stream versions to dispatchers. It
// is
type EventStreamDispatcherRegistry[ID golphin.AggregateID, E golphin.Event] interface {
	Dispatch(ctx context.Context, eventStreamVersion golphin.EventStreamVersion[ID, E]) error
}

// eventStreamDispatcherRegistry resolves the dispatcher for an event stream
// version, routing by aggregate type then default.
type eventStreamDispatcherRegistry[ID golphin.AggregateID, E golphin.Event] struct {
	aggregateRegistry          AggregateRegistry
	defaultDispatcher          EventStreamDispatcher[ID, E]
	dispatchersByAggregateType map[string]EventStreamDispatcher[ID, E]
	middlewares                []EventStreamDispatcherMiddleware[ID, E]
}

// StreamDispatcherOption configures an eventStreamDispatcherRegistry.
type StreamDispatcherOption[ID golphin.AggregateID, E golphin.Event] func(*streamDispatcherRegistryConfig[ID, E]) error

type streamDispatcherRegistryConfig[ID golphin.AggregateID, E golphin.Event] struct {
	aggregateRegistry          AggregateRegistry
	defaultDispatcher          EventStreamDispatcher[ID, E]
	dispatchersByAggregateType map[string]EventStreamDispatcher[ID, E]
	middlewares                []EventStreamDispatcherMiddleware[ID, E]
}

// WithDefaultStreamDispatcher registers the fallback dispatcher.
func WithDefaultStreamDispatcher[ID golphin.AggregateID, E golphin.Event](d EventStreamDispatcher[ID, E]) StreamDispatcherOption[ID, E] {
	return func(c *streamDispatcherRegistryConfig[ID, E]) error {
		c.defaultDispatcher = d
		return nil
	}
}

// WithStreamDispatcherForAggregate registers a dispatcher for an aggregate type.
func WithStreamDispatcherForAggregate[ID golphin.AggregateID, E golphin.Event](aggregateType string, d EventStreamDispatcher[ID, E]) StreamDispatcherOption[ID, E] {
	return func(c *streamDispatcherRegistryConfig[ID, E]) error {
		if _, ok := c.dispatchersByAggregateType[aggregateType]; ok {
			return fmt.Errorf("aggregate type %q already has a stream dispatcher", aggregateType)
		}
		c.dispatchersByAggregateType[aggregateType] = d
		return nil
	}
}

// WithStreamDispatcherMiddleware adds stream dispatcher middlewares.
func WithStreamDispatcherMiddleware[ID golphin.AggregateID, E golphin.Event](ds ...EventStreamDispatcherMiddleware[ID, E]) StreamDispatcherOption[ID, E] {
	return func(c *streamDispatcherRegistryConfig[ID, E]) error {
		c.middlewares = append(c.middlewares, ds...)
		return nil
	}
}

// NewEventStreamDispatcherRegistry builds the registry, validating that every
// aggregate type with a dispatcher is registered in the aggregate registry.
func NewEventStreamDispatcherRegistry[ID golphin.AggregateID, E golphin.Event](aggregateRegistry AggregateRegistry, opts ...StreamDispatcherOption[ID, E]) (EventStreamDispatcherRegistry[ID, E], error) {
	cfg := &streamDispatcherRegistryConfig[ID, E]{
		aggregateRegistry:          aggregateRegistry,
		dispatchersByAggregateType: map[string]EventStreamDispatcher[ID, E]{},
	}
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, err
		}
	}
	for aggregateType := range cfg.dispatchersByAggregateType {
		if _, err := aggregateRegistry.FindByName(aggregateType); err != nil {
			return nil, fmt.Errorf("aggregate type %q: %w", aggregateType, err)
		}
	}
	return &eventStreamDispatcherRegistry[ID, E]{
		aggregateRegistry:          cfg.aggregateRegistry,
		defaultDispatcher:          cfg.defaultDispatcher,
		dispatchersByAggregateType: cfg.dispatchersByAggregateType,
		middlewares:                cfg.middlewares,
	}, nil
}

// Dispatch resolves the dispatcher for the event stream version and executes it.
func (r *eventStreamDispatcherRegistry[ID, E]) Dispatch(ctx context.Context, eventStreamVersion golphin.EventStreamVersion[ID, E]) error {
	dispatched, dispatcher, err := r.prepare(eventStreamVersion)
	if err != nil {
		return err
	}
	execution := EventStreamDispatchFunc[ID, E](func(ctx context.Context, esv DispatchedEventStreamVersion[ID, E]) error {
		return dispatcher.Dispatch(ctx, esv)
	})
	for i := len(r.middlewares) - 1; i >= 0; i-- {
		execution = r.middlewares[i](execution)
	}
	return execution(ctx, dispatched)
}

func (r *eventStreamDispatcherRegistry[ID, E]) prepare(eventStreamVersion golphin.EventStreamVersion[ID, E]) (DispatchedEventStreamVersion[ID, E], EventStreamDispatcher[ID, E], error) {
	metadata, err := r.aggregateRegistry.FindByAggregateID(eventStreamVersion.AggregateID)
	if err != nil {
		return DispatchedEventStreamVersion[ID, E]{}, nil, err
	}
	key, err := metadata.KeyOf(eventStreamVersion.AggregateID)
	if err != nil {
		return DispatchedEventStreamVersion[ID, E]{}, nil, err
	}
	dispatcher, err := r.resolve(metadata)
	if err != nil {
		return DispatchedEventStreamVersion[ID, E]{}, nil, err
	}
	return DispatchedEventStreamVersion[ID, E]{
		EventStreamVersion: eventStreamVersion,
		DispatchedOn:       time.Now(),
		AggregateKey:       key,
	}, dispatcher, nil
}

// resolve picks the dispatcher by aggregate type, then default.
func (r *eventStreamDispatcherRegistry[ID, E]) resolve(metadata golphin.AggregateMetadata) (EventStreamDispatcher[ID, E], error) {
	if d, ok := r.dispatchersByAggregateType[metadata.Name]; ok {
		return d, nil
	}
	if r.defaultDispatcher != nil {
		return r.defaultDispatcher, nil
	}
	return nil, EventStreamDispatcherNotFoundError{AggregateType: metadata.Name}
}
