// Package autoconfigure builds a command bus from declarative config, routing
// each command type to an in-memory or messaging dispatcher.
package autoconfigure

import (
	"context"
	"fmt"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	cmblogging "github.com/gustavogitzel/golphin/commandbus/logging"
	cmemory "github.com/gustavogitzel/golphin/commandbus/memory"
	cmessaging "github.com/gustavogitzel/golphin/commandbus/messaging"
	cmbmetrics "github.com/gustavogitzel/golphin/commandbus/metrics"
	cmbtracing "github.com/gustavogitzel/golphin/commandbus/tracing"
	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/messaging"
	messagingautoconfigure "github.com/gustavogitzel/golphin/messaging/autoconfigure"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
	serializationautoconfigure "github.com/gustavogitzel/golphin/serialization/autoconfigure"
)

// NewCommandBus builds a command bus from config. It wires the in-memory
// dispatcher (from the command handler registry) and one messaging dispatcher
// per publisher, then routes command types to them via the dispatcher registry.
// Logging and metrics dispatcher middlewares are injected unconditionally
// (mandatory observability).
func NewCommandBus(
	ctx context.Context,
	aggregateRegistry *golphin.AggregateRegistry,
	handlers commandbus.CommandHandlerRegistry,
	wiring messagingautoconfigure.Wiring,
	providers serialization.Providers,
	cfg config.BusConfig,
	logger logging.Logger,
	meter metrics.Meter,
) (commandbus.CommandBus, error) {
	var opts []commandbus.DispatcherOption
	opts = append(opts,
		commandbus.WithDispatcherMiddleware(
			cmbtracing.TracingDispatcherMiddleware(),
			cmblogging.LoggingDispatcherMiddleware(logger),
			cmbmetrics.TimingDispatcherMiddleware(meter),
			cmbmetrics.CountingDispatcherMiddleware(meter),
		),
	)

	// In-memory dispatcher(s): handle the configured command types locally. The
	// handler registry is wrapped with logging/metrics handler middlewares.
	memDispatcher := cmemory.NewInMemoryCommandDispatcher(decorateHandlers(handlers, logger, meter))
	for _, d := range cfg.InMemory.Dispatchers {
		for _, ct := range d.CommandTypes {
			opts = append(opts, commandbus.WithDispatcherForCommand(ct, memDispatcher))
		}
		for _, at := range d.AggregateTypes {
			opts = append(opts, commandbus.WithDispatcherForAggregate(at, memDispatcher))
		}
		if len(d.CommandTypes) == 0 && len(d.AggregateTypes) == 0 {
			opts = append(opts, commandbus.WithDefaultDispatcher(memDispatcher))
		}
	}

	// Messaging dispatcher(s): one per publisher.
	for _, pub := range cfg.Messaging.Publishers {
		if !pub.IsEnabled() {
			continue
		}
		serializer, err := serializationautoconfigure.ResolveSerializer(providers, pub.Serialization, meter)
		if err != nil {
			return nil, fmt.Errorf("command-bus publisher %q: %w", pub.Endpoint, err)
		}
		publisher, err := wiring.Publisher(ctx, pub)
		if err != nil {
			return nil, err
		}
		msgDispatcher := cmessaging.NewMessagingCommandDispatcher(serializer, publisher)
		for _, ct := range pub.CommandTypes {
			opts = append(opts, commandbus.WithDispatcherForCommand(ct, msgDispatcher))
		}
		for _, at := range pub.AggregateTypes {
			opts = append(opts, commandbus.WithDispatcherForAggregate(at, msgDispatcher))
		}
		if len(pub.CommandTypes) == 0 && len(pub.AggregateTypes) == 0 {
			opts = append(opts, commandbus.WithDefaultDispatcher(msgDispatcher))
		}
	}

	registry, err := commandbus.NewCommandDispatcherRegistry(aggregateRegistry, opts...)
	if err != nil {
		return nil, err
	}
	return commandbus.NewCommandBus(registry), nil
}

// NewCommandSubscribers builds Kafka command subscribers from config: one
// subscriber per `subscribers[]` entry. Commands are deserialized from the Avro
// converter registry by schema type, then routed to the command handler
// registry. The caller combines the subscribers into a messaging.MessageConsumer.
func NewCommandSubscribers(
	aggregateRegistry *golphin.AggregateRegistry,
	handlers commandbus.CommandHandlerRegistry,
	providers serialization.Providers,
	wiring messagingautoconfigure.Wiring,
	cfg config.BusConfig,
	logger logging.Logger,
	meter metrics.Meter,
) ([]messaging.MessageSubscriber, error) {
	decorated := decorateHandlers(handlers, logger, meter)
	var subscribers []messaging.MessageSubscriber
	for _, sub := range cfg.Messaging.Subscribers {
		if !sub.IsEnabled() {
			continue
		}
		deserializer, err := serializationautoconfigure.ResolveDeserializer(providers, sub.Serialization)
		if err != nil {
			return nil, fmt.Errorf("command-bus subscriber %q: %w", sub.Endpoint, err)
		}
		handler := cmessaging.NewMessagingCommandHandler(decorated, aggregateRegistry, deserializer)
		subscriber, err := wiring.Subscriber(sub.Config, sub, handler)
		if err != nil {
			return nil, err
		}
		subscribers = append(subscribers, subscriber)
	}
	return subscribers, nil
}

// decorateHandlers wraps the command handler registry with logging and metrics
// handler middlewares (mandatory observability).
func decorateHandlers(handlers commandbus.CommandHandlerRegistry, logger logging.Logger, meter metrics.Meter) commandbus.CommandHandlerRegistry {
	return &middlewareHandlerRegistry{
		delegate: handlers,
		middlewares: []commandbus.HandlerMiddleware{
			cmbtracing.TracingHandlerMiddleware(),
			cmblogging.LoggingHandlerMiddleware(logger),
			cmbmetrics.TimingHandlerMiddleware(meter),
			cmbmetrics.CountingHandlerMiddleware(meter),
		},
	}
}

type middlewareHandlerRegistry struct {
	delegate    commandbus.CommandHandlerRegistry
	middlewares []commandbus.HandlerMiddleware
}

func (r *middlewareHandlerRegistry) Handle(ctx context.Context, command commandbus.HandledCommand) (any, error) {
	exec := commandbus.HandleFunc(func(ctx context.Context, command commandbus.HandledCommand) (any, error) {
		return r.delegate.Handle(ctx, command)
	})
	for i := len(r.middlewares) - 1; i >= 0; i-- {
		exec = r.middlewares[i](exec)
	}
	return exec(ctx, command)
}
