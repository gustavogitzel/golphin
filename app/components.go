package app

import (
	"context"
	"fmt"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	commandbusautoconfigure "github.com/gustavogitzel/golphin/commandbus/autoconfigure"
	commandbusmutex "github.com/gustavogitzel/golphin/commandbus/mutex"
	"github.com/gustavogitzel/golphin/eventbus"
	eventbusautoconfigure "github.com/gustavogitzel/golphin/eventbus/autoconfigure"
	"github.com/gustavogitzel/golphin/eventsourcing"
	"github.com/gustavogitzel/golphin/eventstore"
	eventstoreendpoints "github.com/gustavogitzel/golphin/eventstore/endpoints"
	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/projection"
	projectionlogging "github.com/gustavogitzel/golphin/projection/logging"
	projectionmetrics "github.com/gustavogitzel/golphin/projection/metrics"
	projectiontracing "github.com/gustavogitzel/golphin/projection/tracing"
	"github.com/gustavogitzel/golphin/querybus"
	querybusautoconfigure "github.com/gustavogitzel/golphin/querybus/autoconfigure"
	"github.com/gustavogitzel/golphin/relay"
	relaylogging "github.com/gustavogitzel/golphin/relay/logging"
	relaymetrics "github.com/gustavogitzel/golphin/relay/metrics"
	relaytracing "github.com/gustavogitzel/golphin/relay/tracing"
	"github.com/gustavogitzel/golphin/snapshotbus"
	snapshotbusautoconfigure "github.com/gustavogitzel/golphin/snapshotbus/autoconfigure"
	snapshotstoreendpoints "github.com/gustavogitzel/golphin/snapshotstore/endpoints"
	"github.com/gustavogitzel/golphin/snapshotter"
	snapshotterendpoints "github.com/gustavogitzel/golphin/snapshotter/endpoints"
	snapshotterlogging "github.com/gustavogitzel/golphin/snapshotter/logging"
	snapshottermetrics "github.com/gustavogitzel/golphin/snapshotter/metrics"
	"github.com/gustavogitzel/golphin/storage"
)

// NewCommandHandlerRegistry builds a command handler registry, injecting the
// mutex middleware automatically when a mutex is configured. The application
// only declares the handlers.
func (c *Components) NewCommandHandlerRegistry(opts ...commandbus.HandlerOption) (commandbus.CommandHandlerRegistry, error) {
	if c.Mutex != nil {
		opts = append(opts, commandbus.WithCommandHandlerMiddleware(commandbusmutex.NewMutexCommandHandlerMiddleware(c.Mutex, c.AggregateRegistry)))
	}
	return commandbus.NewCommandHandlerRegistry(opts...)
}

// NewCommandBus builds the command bus from config, wiring in-memory and
// messaging dispatchers. Only the handler registry is supplied; wiring,
// providers, logging and metrics come from the bootstrap.
func (c *Components) NewCommandBus(ctx context.Context, handlers commandbus.CommandHandlerRegistry) (commandbus.CommandBus, error) {
	return commandbusautoconfigure.NewCommandBus(ctx, c.AggregateRegistry, handlers, c.Wiring, c.Providers, c.Config.Golphin.CommandBus, c.Logger, c.Meter)
}

// NewQueryBus builds the in-memory query bus, injecting logging and metrics.
func (c *Components) NewQueryBus(handlers querybus.QueryHandlerRegistry) (querybus.QueryBus, error) {
	return querybusautoconfigure.NewQueryBus(handlers, c.Config.Golphin.QueryBus, c.Logger, c.Meter)
}

// NewEventBus builds the event bus from config.
func (c *Components) NewEventBus(ctx context.Context, handlers eventbus.EventHandlerRegistry) (eventbus.EventBus, error) {
	return eventbusautoconfigure.NewEventBus(ctx, c.AggregateRegistry, handlers, c.Wiring, c.Providers, c.Config.Golphin.EventBus, c.Logger, c.Meter)
}

// NewEventStreamBus builds the event stream bus from config.
func (c *Components) NewEventStreamBus[ID golphin.AggregateID, E golphin.Event](ctx context.Context, handlers eventbus.EventStreamHandlerRegistry[ID, E]) (eventbus.EventStreamBus[ID, E], error) {
	return eventbusautoconfigure.NewEventStreamBus[ID, E](ctx, c.AggregateRegistry, handlers, c.Wiring, c.Providers, c.Config.Golphin.EventStreamBus, c.Logger, c.Meter)
}

// NewSnapshotBus builds the snapshot bus from config.
func (c *Components) NewSnapshotBus[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ctx context.Context, handlers snapshotbus.SnapshotHandlerRegistry[ID, A]) (snapshotbus.SnapshotBus[ID, A], error) {
	return snapshotbusautoconfigure.NewSnapshotBus[ID, A](ctx, c.AggregateRegistry, handlers, c.Wiring, c.Providers, c.Config.Golphin.SnapshotBus, c.Logger, c.Meter)
}

// subscriberSource builds the messaging subscribers for a handler registry. It
// unifies the consumption side: declaring a handler (commands, events, event
// streams or snapshots) also describes what to consume.
type subscriberSource interface {
	build(c *Components) ([]messaging.MessageSubscriber, error)
}

type commandSubscriberSource struct {
	handlers commandbus.CommandHandlerRegistry
}

func (s commandSubscriberSource) build(c *Components) ([]messaging.MessageSubscriber, error) {
	return commandbusautoconfigure.NewCommandSubscribers(c.AggregateRegistry, s.handlers, c.Providers, c.Wiring, c.Config.Golphin.CommandBus, c.Logger, c.Meter)
}

type eventSubscriberSource struct{ handlers eventbus.EventHandlerRegistry }

func (s eventSubscriberSource) build(c *Components) ([]messaging.MessageSubscriber, error) {
	return eventbusautoconfigure.NewEventSubscribers(c.AggregateRegistry, s.handlers, c.Providers, c.Wiring, c.Config.Golphin.EventBus, c.Logger, c.Meter)
}

type eventStreamSubscriberSource[ID golphin.AggregateID, E golphin.Event] struct {
	handlers eventbus.EventStreamHandlerRegistry[ID, E]
}

func (s eventStreamSubscriberSource[ID, E]) build(c *Components) ([]messaging.MessageSubscriber, error) {
	return eventbusautoconfigure.NewEventStreamSubscribers[ID, E](c.AggregateRegistry, s.handlers, c.Providers, c.Wiring, c.Config.Golphin.EventStreamBus, c.Logger, c.Meter)
}

type snapshotSubscriberSource[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	handlers snapshotbus.SnapshotHandlerRegistry[ID, A]
}

func (s snapshotSubscriberSource[ID, A]) build(c *Components) ([]messaging.MessageSubscriber, error) {
	return snapshotbusautoconfigure.NewSnapshotSubscribers[ID, A](c.AggregateRegistry, s.handlers, c.Providers, c.Wiring, c.Config.Golphin.SnapshotBus, c.Logger, c.Meter)
}

// ConsumeCommands marks a command handler registry for consumption.
func (c *Components) ConsumeCommands(handlers commandbus.CommandHandlerRegistry) subscriberSource {
	return commandSubscriberSource{handlers: handlers}
}

// ConsumeEvents marks an event handler registry for consumption.
func (c *Components) ConsumeEvents(handlers eventbus.EventHandlerRegistry) subscriberSource {
	return eventSubscriberSource{handlers: handlers}
}

// ConsumeEventStreams marks an event stream handler registry for consumption.
func (c *Components) ConsumeEventStreams[ID golphin.AggregateID, E golphin.Event](handlers eventbus.EventStreamHandlerRegistry[ID, E]) subscriberSource {
	return eventStreamSubscriberSource[ID, E]{handlers: handlers}
}

// ConsumeSnapshots marks a snapshot handler registry for consumption.
func (c *Components) ConsumeSnapshots[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](handlers snapshotbus.SnapshotHandlerRegistry[ID, A]) subscriberSource {
	return snapshotSubscriberSource[ID, A]{handlers: handlers}
}

// NewConsumer builds a single message consumer from the given handler
// registries, mounting their messaging subscribers internally.
func (c *Components) NewConsumer(sources ...subscriberSource) (messaging.MessageConsumer, error) {
	var subscribers []messaging.MessageSubscriber
	for _, s := range sources {
		ss, err := s.build(c)
		if err != nil {
			return nil, err
		}
		subscribers = append(subscribers, ss...)
	}
	return messaging.NewConsumer(subscribers...)
}

// RegisterAggregateRepository registers an aggregate repository under the given
// aggregate name for the snapshotter. It captures the concrete id/root types so
// the threshold factories can be type-erased; the snapshotter resolves each
// configured threshold (aggregate type) to a registered repository.
func (c *Components) RegisterAggregateRepository[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](name string, repo golphin.AggregateRepository[ID, A]) {
	c.snapshotThresholdFactories[name] = func(value int) (snapshotter.Threshold, error) {
		return snapshotter.NewThreshold[ID, A](name, repo, value)
	}
}

// NewSnapshotter builds the snapshotter from the configured thresholds
// (config `snapshotter.thresholds`), resolving each aggregate type to a
// repository registered via RegisterAggregateRepository. It injects logging and
// metrics middlewares automatically.
func (c *Components) NewSnapshotter() (*snapshotter.Snapshotter, error) {
	var thresholds []snapshotter.Threshold
	for _, t := range c.Config.Golphin.Snapshotter.Thresholds {
		factory, ok := c.snapshotThresholdFactories[t.AggregateType]
		if !ok {
			return nil, fmt.Errorf("golphin/app: no aggregate repository registered for snapshotter aggregate type %q (call RegisterAggregateRepository)", t.AggregateType)
		}
		th, err := factory(t.Threshold)
		if err != nil {
			return nil, err
		}
		thresholds = append(thresholds, th)
	}
	snap, err := snapshotter.NewSnapshotter(snapshotter.SnapshotterConfig{
		EventStoreRegistry:    c.EventStore,
		SnapshotStoreRegistry: c.SnapshotStore,
		AggregateRegistry:     c.AggregateRegistry,
		Thresholds:            thresholds,
		Middlewares: []snapshotter.SnapshotterMiddleware{
			snapshotterlogging.LoggingMiddleware(c.Logger, c.AggregateRegistry),
			snapshottermetrics.TimingMiddleware(c.Meter, c.AggregateRegistry),
			snapshottermetrics.CountingMiddleware(c.Meter, c.AggregateRegistry),
		},
	})
	if err != nil {
		return nil, err
	}
	c.Snapshotter = snap
	return snap, nil
}

// NewCollector returns the standard event-sourced collector: it appends the
// stream to the event store and publishes the stream (event stream bus) and its
// events (event bus). The EventSourcedCommandHandler drives these according to
// the dispatcher behavior and dispatch targets.
func (c *Components) NewCollector[ID golphin.AggregateID, E golphin.Event](
	eventStreamBus eventbus.EventStreamBus[ID, E],
	eventBus eventbus.EventBus,
) eventsourcing.CommandEventStreamCollector[ID, E] {
	collect := eventsourcing.CommandEventStreamCollector[ID, E]{
		Append: func(ctx context.Context, esv golphin.EventStreamVersion[ID, E]) error {
			return eventstore.RegistryAppendToStream[ID, E](ctx, c.EventStore, esv)
		},
		DispatchStream: func(ctx context.Context, esv golphin.EventStreamVersion[ID, E]) error {
			return eventStreamBus.Dispatch(ctx, esv)
		},
		DispatchEvents: func(ctx context.Context, esv golphin.EventStreamVersion[ID, E]) error {
			for _, event := range esv.Events {
				if err := eventBus.Dispatch(ctx, event); err != nil {
					return err
				}
			}
			return nil
		},
	}
	if c.Config.Golphin.EventRelay.Enabled {
		// The relay is the single publisher: append writes to the outbox, and the
		// relay reads it and publishes. Dispatching here would double-publish.
		collect.DispatchStream = func(context.Context, golphin.EventStreamVersion[ID, E]) error { return nil }
		collect.DispatchEvents = func(context.Context, golphin.EventStreamVersion[ID, E]) error { return nil }
	}
	return collect
}

// Postgres returns the shared PostgreSQL pool, or nil when it is not configured.
// It is used to build relay outbox stores (postgres.NewStore).
func (c *Components) Postgres() storage.Pool {
	return c.postgresPool
}

// NewRelay builds a relay with the framework observability middlewares (tracing,
// logging, metrics) prepended as the outermost layers, around any
// application-supplied middlewares.
func (c *Components) NewRelay(cfg relay.Config) (*relay.Relay, error) {
	observability := []relay.WorkerMiddleware{
		relaytracing.TracingWorkerMiddleware(),
		relaylogging.LoggingWorkerMiddleware(c.Logger),
		relaymetrics.TimingWorkerMiddleware(c.Meter),
		relaymetrics.CountingWorkerMiddleware(c.Meter),
	}
	if sp, ok := cfg.Store.(relay.StatsProvider); ok {
		observability = append(observability, relaymetrics.GaugeWorkerMiddleware(c.Meter, sp))
	}
	cfg.Middlewares = append(observability, cfg.Middlewares...)
	return relay.New(cfg)
}

// NewProjectionManager builds a projection manager wired with the framework
// observability middlewares (tracing, logging, metrics) and the postgres
// transaction/checkpoint wiring. The application supplies the source (a
// postgres Source over the event stream table), the event store for
// deserialization, the checkpoint store, and the id-from-string rebuilder.
func (c *Components) NewProjectionManager[ID golphin.AggregateID, E golphin.Event](
	source projection.Source,
	store *eventstore.EventStore,
	checkpoints projection.CheckpointStore,
	idFromString func(string) ID,
) (*projection.Manager[ID, E], error) {
	middlewares := []projection.MiddlewareFactory{
		projectiontracing.TracingProjectionMiddleware(),
		projectionlogging.LoggingProjectionMiddleware(c.Logger),
		projectionmetrics.TimingProjectionMiddleware(c.Meter),
		projectionmetrics.CountingProjectionMiddleware(c.Meter),
	}
	if head, ok := source.(projection.HeadProvider); ok {
		middlewares = append(middlewares, projectionmetrics.GaugeProjectionMiddleware(c.Meter, checkpoints, head))
	}
	return projection.NewManager(projection.Config[ID, E]{
		Source:      source,
		Checkpoints: checkpoints,
		Decode:      projection.EventStoreDecoder[ID, E](store, idFromString),
		Tx:          c.postgresPool,
		Middlewares: middlewares,
	})
}

// RegisterStoreEndpoints mounts the configured event store and snapshot store
// read endpoints onto the mux. They serialize directly as JSON (no converter
// injected by the application).
func (c *Components) RegisterStoreEndpoints[ID golphin.AggregateID, E golphin.Event, A golphin.AggregateRoot[ID]]() error {
	for _, ep := range c.Config.Golphin.EventStore.Endpoints {
		metadata, err := c.AggregateRegistry.FindByName(ep.AggregateType)
		if err != nil {
			return err
		}
		handler, err := eventstoreendpoints.NewEventStoreEndpoints[ID, E](eventstoreendpoints.EventStoreEndpointsConfig[ID, E]{
			BasePath: ep.BasePath,
			Metadata: metadata,
			Registry: c.EventStore,
		})
		if err != nil {
			return err
		}
		handler.Register(c.Mux)
	}
	for _, ep := range c.Config.Golphin.SnapshotStore.Endpoints {
		metadata, err := c.AggregateRegistry.FindByName(ep.AggregateType)
		if err != nil {
			return err
		}
		handler, err := snapshotstoreendpoints.NewSnapshotStoreEndpoints[ID, A](snapshotstoreendpoints.SnapshotStoreEndpointsConfig[ID, A]{
			BasePath: ep.BasePath,
			Metadata: metadata,
			Registry: c.SnapshotStore,
		})
		if err != nil {
			return err
		}
		handler.Register(c.Mux)
	}
	return nil
}

// RegisterSnapshotterEndpoints mounts the configured snapshotter trigger
// endpoints onto the mux, resolving each endpoint's aggregate metadata by its
// configured aggregate type. It requires the snapshotter to have been built
// with NewSnapshotter.
func (c *Components) RegisterSnapshotterEndpoints[ID golphin.AggregateID]() error {
	if c.Snapshotter == nil {
		return fmt.Errorf("golphin/app: snapshotter not built (call NewSnapshotter before RegisterSnapshotterEndpoints)")
	}
	for _, ep := range c.Config.Golphin.Snapshotter.Endpoints {
		metadata, err := c.AggregateRegistry.FindByName(ep.AggregateType)
		if err != nil {
			return err
		}
		handler, err := snapshotterendpoints.NewSnapshotterEndpoints[ID](snapshotterendpoints.SnapshotterEndpointsConfig[ID]{
			BasePath:    ep.BasePath,
			Metadata:    metadata,
			Snapshotter: c.Snapshotter,
		})
		if err != nil {
			return err
		}
		handler.Register(c.Mux)
	}
	return nil
}
