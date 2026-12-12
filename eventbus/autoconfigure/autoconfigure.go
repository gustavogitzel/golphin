// Package autoconfigure builds event and event-stream buses from declarative
// config, routing each event type (or aggregate type) to an in-memory or
// messaging dispatcher.
package autoconfigure

import (
	"context"
	"fmt"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/eventbus"
	ebcorrelation "github.com/gustavogitzel/golphin/eventbus/correlation"
	eblogging "github.com/gustavogitzel/golphin/eventbus/logging"
	ememory "github.com/gustavogitzel/golphin/eventbus/memory"
	emessaging "github.com/gustavogitzel/golphin/eventbus/messaging"
	ebmetrics "github.com/gustavogitzel/golphin/eventbus/metrics"
	ebtracing "github.com/gustavogitzel/golphin/eventbus/tracing"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/messaging"
	messagingautoconfigure "github.com/gustavogitzel/golphin/messaging/autoconfigure"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
	serializationautoconfigure "github.com/gustavogitzel/golphin/serialization/autoconfigure"
)

// NewEventBus builds an event bus from config. It wires the in-memory dispatcher
// (from the event handler registry) and one messaging dispatcher per publisher,
// then routes event types to them via the dispatcher registry. Logging and
// metrics dispatcher middlewares are injected unconditionally.
func NewEventBus(
	ctx context.Context,
	aggregateRegistry *golphin.AggregateRegistry,
	handlers eventbus.EventHandlerRegistry,
	wiring messagingautoconfigure.Wiring,
	providers serialization.Providers,
	cfg config.BusConfig,
	logger logging.Logger,
	meter metrics.Meter,
) (eventbus.EventBus, error) {
	var opts []eventbus.DispatcherOption
	opts = append(opts,
		eventbus.WithDispatcherMiddleware(
			ebcorrelation.DispatchMiddleware(),
			ebtracing.TracingDispatcherMiddleware(),
			eblogging.LoggingDispatcherMiddleware(logger),
			ebmetrics.TimingDispatcherMiddleware(meter),
			ebmetrics.CountingDispatcherMiddleware(meter),
		),
	)

	memDispatcher := ememory.NewInMemoryEventDispatcher(decorateHandlers(handlers, logger, meter))
	for _, d := range cfg.InMemory.Dispatchers {
		for _, et := range d.EventTypes {
			opts = append(opts, eventbus.WithDispatcherForEvent(et, memDispatcher))
		}
		for _, at := range d.AggregateTypes {
			opts = append(opts, eventbus.WithDispatcherForAggregate(at, memDispatcher))
		}
		if len(d.EventTypes) == 0 && len(d.AggregateTypes) == 0 {
			opts = append(opts, eventbus.WithDefaultDispatcher(memDispatcher))
		}
	}

	for _, pub := range cfg.Messaging.Publishers {
		if !pub.IsEnabled() {
			continue
		}
		serializer, err := serializationautoconfigure.ResolveSerializer(providers, pub.Serialization, meter)
		if err != nil {
			return nil, fmt.Errorf("event-bus publisher %q: %w", pub.Endpoint, err)
		}
		publisher, err := wiring.Publisher(ctx, pub)
		if err != nil {
			return nil, err
		}
		msgDispatcher := emessaging.NewMessagingEventDispatcher(serializer, publisher)
		for _, et := range pub.EventTypes {
			opts = append(opts, eventbus.WithDispatcherForEvent(et, msgDispatcher))
		}
		for _, at := range pub.AggregateTypes {
			opts = append(opts, eventbus.WithDispatcherForAggregate(at, msgDispatcher))
		}
		if len(pub.EventTypes) == 0 && len(pub.AggregateTypes) == 0 {
			opts = append(opts, eventbus.WithDefaultDispatcher(msgDispatcher))
		}
	}

	registry, err := eventbus.NewEventDispatcherRegistry(aggregateRegistry, opts...)
	if err != nil {
		return nil, err
	}
	return eventbus.NewEventBus(registry), nil
}

// NewEventStreamBus builds an event stream bus from config. It wires one
// messaging dispatcher per publisher and routes aggregate types to them.
func NewEventStreamBus[ID golphin.AggregateID, E golphin.Event](
	ctx context.Context,
	aggregateRegistry *golphin.AggregateRegistry,
	handlers eventbus.EventStreamHandlerRegistry[ID, E],
	wiring messagingautoconfigure.Wiring,
	providers serialization.Providers,
	cfg config.BusConfig,
	logger logging.Logger,
	meter metrics.Meter,
) (eventbus.EventStreamBus[ID, E], error) {
	var opts []eventbus.StreamDispatcherOption[ID, E]
	opts = append(opts,
		eventbus.WithStreamDispatcherMiddleware[ID, E](
			ebtracing.TracingEventStreamDispatcherMiddleware[ID, E](),
			eblogging.LoggingEventStreamDispatcherMiddleware[ID, E](logger),
			ebmetrics.TimingEventStreamDispatcherMiddleware[ID, E](meter),
			ebmetrics.CountingEventStreamDispatcherMiddleware[ID, E](meter),
		),
	)

	memDispatcher := ememory.NewInMemoryEventStreamDispatcher[ID, E](decorateStreamHandlers[ID, E](handlers, logger, meter))
	for _, d := range cfg.InMemory.Dispatchers {
		for _, at := range d.AggregateTypes {
			opts = append(opts, eventbus.WithStreamDispatcherForAggregate[ID, E](at, memDispatcher))
		}
		if len(d.AggregateTypes) == 0 {
			opts = append(opts, eventbus.WithDefaultStreamDispatcher[ID, E](memDispatcher))
		}
	}

	for _, pub := range cfg.Messaging.Publishers {
		if !pub.IsEnabled() {
			continue
		}
		serializer, err := serializationautoconfigure.ResolveCollectionSerializer(providers, pub.Serialization, meter)
		if err != nil {
			return nil, fmt.Errorf("event-stream-bus publisher %q: %w", pub.Endpoint, err)
		}
		publisher, err := wiring.Publisher(ctx, pub)
		if err != nil {
			return nil, err
		}
		dispatcher := emessaging.NewMessagingEventStreamDispatcher[ID, E](serializer, publisher)
		for _, at := range pub.AggregateTypes {
			opts = append(opts, eventbus.WithStreamDispatcherForAggregate[ID, E](at, dispatcher))
		}
		if len(pub.AggregateTypes) == 0 {
			opts = append(opts, eventbus.WithDefaultStreamDispatcher[ID, E](dispatcher))
		}
	}

	registry, err := eventbus.NewEventStreamDispatcherRegistry[ID, E](aggregateRegistry, opts...)
	if err != nil {
		return nil, err
	}
	return eventbus.NewEventStreamBus[ID, E](registry), nil
}

// NewEventSubscribers builds Kafka event subscribers from config: one subscriber
// per `subscribers[]` entry. Events are deserialized from the Avro converter
// registry by schema type, then routed to the event handler registry.
func NewEventSubscribers(
	aggregateRegistry *golphin.AggregateRegistry,
	handlers eventbus.EventHandlerRegistry,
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
			return nil, fmt.Errorf("event-bus subscriber %q: %w", sub.Endpoint, err)
		}
		handler := emessaging.NewMessagingEventHandler(decorated, aggregateRegistry, deserializer)
		subscriber, err := wiring.Subscriber(sub.Config, sub, handler)
		if err != nil {
			return nil, err
		}
		subscribers = append(subscribers, subscriber)
	}
	return subscribers, nil
}

// decorateHandlers wraps the event handler registry with logging and metrics
// handler middlewares (mandatory observability).
func decorateHandlers(handlers eventbus.EventHandlerRegistry, logger logging.Logger, meter metrics.Meter) eventbus.EventHandlerRegistry {
	return &middlewareHandlerRegistry{
		delegate: handlers,
		middlewares: []eventbus.HandlerMiddleware{
			ebcorrelation.HandlerMiddleware(),
			eblogging.LoggingHandlerMiddleware(logger),
			ebmetrics.TimingHandlerMiddleware(meter),
			ebmetrics.CountingHandlerMiddleware(meter),
		},
	}
}

type middlewareHandlerRegistry struct {
	delegate    eventbus.EventHandlerRegistry
	middlewares []eventbus.HandlerMiddleware
}

func (r *middlewareHandlerRegistry) Handle(ctx context.Context, event eventbus.HandledEvent) error {
	exec := eventbus.HandleFunc(func(ctx context.Context, event eventbus.HandledEvent) error {
		return r.delegate.Handle(ctx, event)
	})
	for i := len(r.middlewares) - 1; i >= 0; i-- {
		exec = r.middlewares[i](exec)
	}
	return exec(ctx, event)
}

// NewEventStreamSubscribers builds Kafka event stream subscribers from config.
func NewEventStreamSubscribers[ID golphin.AggregateID, E golphin.Event](
	aggregateRegistry *golphin.AggregateRegistry,
	handlers eventbus.EventStreamHandlerRegistry[ID, E],
	providers serialization.Providers,
	wiring messagingautoconfigure.Wiring,
	cfg config.BusConfig,
	logger logging.Logger,
	meter metrics.Meter,
) ([]messaging.MessageSubscriber, error) {
	decorated := decorateStreamHandlers[ID, E](handlers, logger, meter)
	var subscribers []messaging.MessageSubscriber
	for _, sub := range cfg.Messaging.Subscribers {
		if !sub.IsEnabled() {
			continue
		}
		deserializer, err := serializationautoconfigure.ResolveCollectionDeserializer(providers, sub.Serialization)
		if err != nil {
			return nil, fmt.Errorf("event-stream-bus subscriber %q: %w", sub.Endpoint, err)
		}
		handler := emessaging.NewMessagingEventStreamHandler[ID, E](decorated, aggregateRegistry, deserializer)
		subscriber, err := wiring.Subscriber(sub.Config, sub, handler)
		if err != nil {
			return nil, err
		}
		subscribers = append(subscribers, subscriber)
	}
	return subscribers, nil
}

// decorateStreamHandlers wraps the event stream handler registry with logging
// and metrics handler middlewares (mandatory observability).
func decorateStreamHandlers[ID golphin.AggregateID, E golphin.Event](handlers eventbus.EventStreamHandlerRegistry[ID, E], logger logging.Logger, meter metrics.Meter) eventbus.EventStreamHandlerRegistry[ID, E] {
	return &middlewareStreamHandlerRegistry[ID, E]{
		delegate: handlers,
		middlewares: []eventbus.EventStreamHandlerMiddleware[ID, E]{
			ebtracing.TracingEventStreamHandlerMiddleware[ID, E](),
			eblogging.LoggingEventStreamHandlerMiddleware[ID, E](logger),
			ebmetrics.TimingEventStreamHandlerMiddleware[ID, E](meter),
			ebmetrics.CountingEventStreamHandlerMiddleware[ID, E](meter),
		},
	}
}

type middlewareStreamHandlerRegistry[ID golphin.AggregateID, E golphin.Event] struct {
	delegate    eventbus.EventStreamHandlerRegistry[ID, E]
	middlewares []eventbus.EventStreamHandlerMiddleware[ID, E]
}

func (r *middlewareStreamHandlerRegistry[ID, E]) Handle(ctx context.Context, esv eventbus.HandledEventStreamVersion[ID, E]) error {
	exec := eventbus.EventStreamHandleFunc[ID, E](func(ctx context.Context, esv eventbus.HandledEventStreamVersion[ID, E]) error {
		return r.delegate.Handle(ctx, esv)
	})
	for i := len(r.middlewares) - 1; i >= 0; i-- {
		exec = r.middlewares[i](exec)
	}
	return exec(ctx, esv)
}
