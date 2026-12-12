package eventbus

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin"
)

// AggregateRegistry is the minimal interface the event bus consumes.
type AggregateRegistry interface {
	FindByName(name string) (golphin.AggregateMetadata, error)
	FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error)
}

// EventDispatcherRegistry routes events to dispatchers.
type EventDispatcherRegistry interface {
	Dispatch(ctx context.Context, event golphin.Event) error
}

// eventDispatcherRegistry resolves the dispatcher for an event.
type eventDispatcherRegistry struct {
	aggregateRegistry          AggregateRegistry
	defaultDispatcher          EventDispatcher
	dispatchersByEventType     map[string]EventDispatcher
	dispatchersByAggregateType map[string]EventDispatcher
	middlewares                []DispatchMiddleware
}

// DispatcherOption configures an eventDispatcherRegistry.
type DispatcherOption func(*dispatcherRegistryConfig) error

type dispatcherRegistryConfig struct {
	aggregateRegistry          AggregateRegistry
	defaultDispatcher          EventDispatcher
	dispatchersByEventType     map[string]EventDispatcher
	dispatchersByAggregateType map[string]EventDispatcher
	middlewares                []DispatchMiddleware
}

// WithDefaultDispatcher registers the fallback dispatcher.
func WithDefaultDispatcher(d EventDispatcher) DispatcherOption {
	return func(c *dispatcherRegistryConfig) error {
		c.defaultDispatcher = d
		return nil
	}
}

// WithDispatcherForEvent registers a dispatcher for an event type name
// (the concrete event type's reflect name, e.g. "order.OrderCreated").
func WithDispatcherForEvent(eventType string, d EventDispatcher) DispatcherOption {
	return func(c *dispatcherRegistryConfig) error {
		if _, ok := c.dispatchersByEventType[eventType]; ok {
			return fmt.Errorf("event type %q already has a dispatcher", eventType)
		}
		c.dispatchersByEventType[eventType] = d
		return nil
	}
}

// WithDispatcherForAggregate registers a dispatcher for an aggregate type.
func WithDispatcherForAggregate(aggregateType string, d EventDispatcher) DispatcherOption {
	return func(c *dispatcherRegistryConfig) error {
		if _, ok := c.dispatchersByAggregateType[aggregateType]; ok {
			return fmt.Errorf("aggregate type %q already has a dispatcher", aggregateType)
		}
		c.dispatchersByAggregateType[aggregateType] = d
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

// NewEventDispatcherRegistry builds the registry, validating that every
// aggregate type with a dispatcher is registered in the aggregate registry.
func NewEventDispatcherRegistry(aggregateRegistry AggregateRegistry, opts ...DispatcherOption) (EventDispatcherRegistry, error) {
	cfg := &dispatcherRegistryConfig{
		aggregateRegistry:          aggregateRegistry,
		dispatchersByEventType:     map[string]EventDispatcher{},
		dispatchersByAggregateType: map[string]EventDispatcher{},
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
	return &eventDispatcherRegistry{
		aggregateRegistry:          cfg.aggregateRegistry,
		defaultDispatcher:          cfg.defaultDispatcher,
		dispatchersByEventType:     cfg.dispatchersByEventType,
		dispatchersByAggregateType: cfg.dispatchersByAggregateType,
		middlewares:                cfg.middlewares,
	}, nil
}

// Dispatch resolves the dispatcher for the event and executes it.
func (r *eventDispatcherRegistry) Dispatch(ctx context.Context, event golphin.Event) error {
	dispatched, dispatcher, err := r.prepare(event)
	if err != nil {
		return err
	}
	execution := DispatchFunc(func(ctx context.Context, d DispatchedEvent) error {
		return dispatcher.Dispatch(ctx, d)
	})
	for i := len(r.middlewares) - 1; i >= 0; i-- {
		execution = r.middlewares[i](execution)
	}
	return execution(ctx, dispatched)
}

func (r *eventDispatcherRegistry) prepare(event golphin.Event) (DispatchedEvent, EventDispatcher, error) {
	metadata, err := r.aggregateRegistry.FindByAggregateID(event.AggregateID())
	if err != nil {
		return DispatchedEvent{}, nil, err
	}
	key, err := metadata.KeyOf(event.AggregateID())
	if err != nil {
		return DispatchedEvent{}, nil, err
	}
	dispatcher, err := r.resolve(event, metadata)
	if err != nil {
		return DispatchedEvent{}, nil, err
	}
	return DispatchedEvent{
		Event:        event,
		DispatchedOn: time.Now(),
		AggregateKey: key,
	}, dispatcher, nil
}

// resolve picks the dispatcher by event type, then aggregate type, then default.
func (r *eventDispatcherRegistry) resolve(event golphin.Event, metadata golphin.AggregateMetadata) (EventDispatcher, error) {
	if d, ok := r.dispatchersByEventType[reflect.TypeOf(event).String()]; ok {
		return d, nil
	}
	if d, ok := r.dispatchersByAggregateType[metadata.Name]; ok {
		return d, nil
	}
	if r.defaultDispatcher != nil {
		return r.defaultDispatcher, nil
	}
	return nil, EventDispatcherNotFoundError{EventType: reflect.TypeOf(event).String()}
}
