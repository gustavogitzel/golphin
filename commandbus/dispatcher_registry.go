package commandbus

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin"
)

// AggregateRegistry is the minimal interface the command bus consumes.
type AggregateRegistry interface {
	FindByName(name string) (golphin.AggregateMetadata, error)
	FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error)
}

// CommandDispatcherRegistry routes commands to dispatchers.
type CommandDispatcherRegistry interface {
	Dispatch(ctx context.Context, command Command) error
	DispatchAndReturn(ctx context.Context, command Command) (any, error)
}

// commandDispatcherRegistry resolves the dispatcher for a command.
type commandDispatcherRegistry struct {
	aggregateRegistry          AggregateRegistry
	defaultDispatcher          CommandDispatcher
	dispatchersByCommandType   map[string]CommandDispatcher
	dispatchersByAggregateType map[string]CommandDispatcher
	middlewares                []DispatchMiddleware
}

// DispatcherOption configures a commandDispatcherRegistry.
type DispatcherOption func(*dispatcherRegistryConfig) error

type dispatcherRegistryConfig struct {
	aggregateRegistry          AggregateRegistry
	defaultDispatcher          CommandDispatcher
	dispatchersByCommandType   map[string]CommandDispatcher
	dispatchersByAggregateType map[string]CommandDispatcher
	middlewares                []DispatchMiddleware
}

// WithDefaultDispatcher registers the fallback dispatcher.
func WithDefaultDispatcher(d CommandDispatcher) DispatcherOption {
	return func(c *dispatcherRegistryConfig) error {
		c.defaultDispatcher = d
		return nil
	}
}

// WithDispatcherForCommand registers a dispatcher for a command type name
// (the concrete command type's reflect name, e.g. "order.CreateOrderCommand").
func WithDispatcherForCommand(commandType string, d CommandDispatcher) DispatcherOption {
	return func(c *dispatcherRegistryConfig) error {
		if _, ok := c.dispatchersByCommandType[commandType]; ok {
			return fmt.Errorf("command type %q already has a dispatcher", commandType)
		}
		c.dispatchersByCommandType[commandType] = d
		return nil
	}
}

// WithDispatcherForAggregate registers a dispatcher for an aggregate type.
func WithDispatcherForAggregate(aggregateType string, d CommandDispatcher) DispatcherOption {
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

// NewCommandDispatcherRegistry builds the registry, validating that every
// aggregate type with a dispatcher is registered in the aggregate registry.
func NewCommandDispatcherRegistry(aggregateRegistry AggregateRegistry, opts ...DispatcherOption) (CommandDispatcherRegistry, error) {
	cfg := &dispatcherRegistryConfig{
		aggregateRegistry:          aggregateRegistry,
		dispatchersByCommandType:   map[string]CommandDispatcher{},
		dispatchersByAggregateType: map[string]CommandDispatcher{},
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
	return &commandDispatcherRegistry{
		aggregateRegistry:          cfg.aggregateRegistry,
		defaultDispatcher:          cfg.defaultDispatcher,
		dispatchersByCommandType:   cfg.dispatchersByCommandType,
		dispatchersByAggregateType: cfg.dispatchersByAggregateType,
		middlewares:                cfg.middlewares,
	}, nil
}

// Dispatch executes the command and discards its result. It routes through
// each dispatcher's fire-and-forget Dispatch (not DispatchAndReturn), so
// messaging dispatchers (which cannot return a result) work.
func (r *commandDispatcherRegistry) Dispatch(ctx context.Context, command Command) error {
	dispatched, dispatcher, err := r.prepare(command)
	if err != nil {
		return err
	}
	execution := DispatchFunc(func(ctx context.Context, d DispatchedCommand) (any, error) {
		return nil, dispatcher.Dispatch(ctx, d)
	})
	for i := len(r.middlewares) - 1; i >= 0; i-- {
		execution = r.middlewares[i](execution)
	}
	_, err = execution(ctx, dispatched)
	return err
}

// DispatchAndReturn executes the command and returns its result.
func (r *commandDispatcherRegistry) DispatchAndReturn(ctx context.Context, command Command) (any, error) {
	dispatched, dispatcher, err := r.prepare(command)
	if err != nil {
		return nil, err
	}
	execution := DispatchFunc(func(ctx context.Context, d DispatchedCommand) (any, error) {
		return dispatcher.DispatchAndReturn(ctx, d)
	})
	for i := len(r.middlewares) - 1; i >= 0; i-- {
		execution = r.middlewares[i](execution)
	}
	return execution(ctx, dispatched)
}

func (r *commandDispatcherRegistry) prepare(command Command) (DispatchedCommand, CommandDispatcher, error) {
	metadata, err := r.aggregateRegistry.FindByAggregateID(command.AggregateID())
	if err != nil {
		return DispatchedCommand{}, nil, err
	}
	dispatcher, err := r.resolve(command, metadata)
	if err != nil {
		return DispatchedCommand{}, nil, err
	}
	return DispatchedCommand{
		Command:           command,
		DispatchedOn:      time.Now(),
		AggregateMetadata: metadata,
	}, dispatcher, nil
}

// resolve picks the dispatcher by command type, then aggregate type, then default.
func (r *commandDispatcherRegistry) resolve(command Command, metadata golphin.AggregateMetadata) (CommandDispatcher, error) {
	if d, ok := r.dispatchersByCommandType[reflect.TypeOf(command).String()]; ok {
		return d, nil
	}
	if d, ok := r.dispatchersByAggregateType[metadata.Name]; ok {
		return d, nil
	}
	if r.defaultDispatcher != nil {
		return r.defaultDispatcher, nil
	}
	return nil, CommandDispatcherNotFoundError{AggregateType: metadata.Name}
}
