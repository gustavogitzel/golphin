// Package autoconfigure builds snapshot buses from declarative config: a single
// publish bus (messaging dispatcher) and, on the consuming side, snapshot
// subscribers that route to a snapshot handler registry.
package autoconfigure

import (
	"context"
	"fmt"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/messaging"
	messagingautoconfigure "github.com/gustavogitzel/golphin/messaging/autoconfigure"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
	serializationautoconfigure "github.com/gustavogitzel/golphin/serialization/autoconfigure"
	"github.com/gustavogitzel/golphin/snapshotbus"
	snapshotbuslogging "github.com/gustavogitzel/golphin/snapshotbus/logging"
	smemory "github.com/gustavogitzel/golphin/snapshotbus/memory"
	smessaging "github.com/gustavogitzel/golphin/snapshotbus/messaging"
	snapshotbusmetrics "github.com/gustavogitzel/golphin/snapshotbus/metrics"
)

// NewSnapshotBus builds the snapshot bus from config. It wires the in-memory
// dispatcher (from the snapshot handler registry) and one messaging dispatcher
// per publisher, then routes aggregate types to them via the dispatcher
// registry. Logging and metrics dispatcher middlewares are injected
// unconditionally.
func NewSnapshotBus[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](
	ctx context.Context,
	aggregateRegistry *golphin.AggregateRegistry,
	handlers snapshotbus.SnapshotHandlerRegistry[ID, A],
	wiring messagingautoconfigure.Wiring,
	providers serialization.Providers,
	cfg config.BusConfig,
	logger logging.Logger,
	meter metrics.Meter,
) (snapshotbus.SnapshotBus[ID, A], error) {
	var opts []snapshotbus.SnapshotDispatcherOption[ID, A]
	opts = append(opts,
		snapshotbus.WithSnapshotDispatcherMiddleware[ID, A](
			snapshotbuslogging.LoggingSnapshotDispatcherMiddleware[ID, A](logger),
			snapshotbusmetrics.TimingSnapshotDispatcherMiddleware[ID, A](meter),
			snapshotbusmetrics.CountingSnapshotDispatcherMiddleware[ID, A](meter),
		),
	)

	memDispatcher := smemory.NewInMemorySnapshotDispatcher[ID, A](decorateSnapshotHandlers[ID, A](handlers, logger, meter))
	for _, d := range cfg.InMemory.Dispatchers {
		for _, at := range d.AggregateTypes {
			opts = append(opts, snapshotbus.WithSnapshotDispatcherForAggregate[ID, A](at, memDispatcher))
		}
		if len(d.AggregateTypes) == 0 {
			opts = append(opts, snapshotbus.WithDefaultSnapshotDispatcher[ID, A](memDispatcher))
		}
	}

	for _, pub := range cfg.Messaging.Publishers {
		if !pub.IsEnabled() {
			continue
		}
		serializer, err := serializationautoconfigure.ResolveSerializer(providers, pub.Serialization, meter)
		if err != nil {
			return nil, fmt.Errorf("snapshot-bus publisher %q: %w", pub.Endpoint, err)
		}
		publisher, err := wiring.Publisher(ctx, pub)
		if err != nil {
			return nil, err
		}
		dispatcher := smessaging.NewMessagingSnapshotDispatcher[ID, A](serializer, publisher)
		for _, at := range pub.AggregateTypes {
			opts = append(opts, snapshotbus.WithSnapshotDispatcherForAggregate[ID, A](at, dispatcher))
		}
		if len(pub.AggregateTypes) == 0 {
			opts = append(opts, snapshotbus.WithDefaultSnapshotDispatcher[ID, A](dispatcher))
		}
	}

	registry, err := snapshotbus.NewSnapshotDispatcherRegistry[ID, A](aggregateRegistry, opts...)
	if err != nil {
		return nil, err
	}
	return snapshotbus.NewSnapshotBus[ID, A](registry), nil
}

// NewSnapshotSubscribers builds Kafka snapshot subscribers from config: one
// subscriber per `subscribers[]` entry. Snapshots are deserialized from the Avro
// converter registry by type, then routed to the snapshot handler registry
// (which, on the API side, persists them via a snapshot store handler). The
// caller combines the subscribers into a messaging.MessageConsumer.
func NewSnapshotSubscribers[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](
	aggregateRegistry *golphin.AggregateRegistry,
	handlers snapshotbus.SnapshotHandlerRegistry[ID, A],
	providers serialization.Providers,
	wiring messagingautoconfigure.Wiring,
	cfg config.BusConfig,
	logger logging.Logger,
	meter metrics.Meter,
) ([]messaging.MessageSubscriber, error) {
	decorated := decorateSnapshotHandlers[ID, A](handlers, logger, meter)
	var subscribers []messaging.MessageSubscriber
	for _, sub := range cfg.Messaging.Subscribers {
		if !sub.IsEnabled() {
			continue
		}
		deserializer, err := serializationautoconfigure.ResolveDeserializer(providers, sub.Serialization)
		if err != nil {
			return nil, fmt.Errorf("snapshot-bus subscriber %q: %w", sub.Endpoint, err)
		}
		handler := smessaging.NewMessagingSnapshotHandler[ID, A](decorated, aggregateRegistry, deserializer)
		subscriber, err := wiring.Subscriber(sub.Config, sub, handler)
		if err != nil {
			return nil, err
		}
		subscribers = append(subscribers, subscriber)
	}
	return subscribers, nil
}

// decorateSnapshotHandlers wraps the snapshot handler registry with logging and
// metrics handler middlewares (mandatory observability).
func decorateSnapshotHandlers[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](handlers snapshotbus.SnapshotHandlerRegistry[ID, A], logger logging.Logger, meter metrics.Meter) snapshotbus.SnapshotHandlerRegistry[ID, A] {
	return &middlewareSnapshotHandlerRegistry[ID, A]{
		delegate: handlers,
		middlewares: []snapshotbus.SnapshotHandlerMiddleware[ID, A]{
			snapshotbuslogging.LoggingSnapshotHandlerMiddleware[ID, A](logger),
			snapshotbusmetrics.TimingSnapshotHandlerMiddleware[ID, A](meter),
			snapshotbusmetrics.CountingSnapshotHandlerMiddleware[ID, A](meter),
		},
	}
}

type middlewareSnapshotHandlerRegistry[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	delegate    snapshotbus.SnapshotHandlerRegistry[ID, A]
	middlewares []snapshotbus.SnapshotHandlerMiddleware[ID, A]
}

func (r *middlewareSnapshotHandlerRegistry[ID, A]) Handle(ctx context.Context, snapshot snapshotbus.HandledSnapshot[ID, A]) error {
	exec := snapshotbus.SnapshotHandleFunc[ID, A](func(ctx context.Context, snapshot snapshotbus.HandledSnapshot[ID, A]) error {
		return r.delegate.Handle(ctx, snapshot)
	})
	for i := len(r.middlewares) - 1; i >= 0; i-- {
		exec = r.middlewares[i](exec)
	}
	return exec(ctx, snapshot)
}
