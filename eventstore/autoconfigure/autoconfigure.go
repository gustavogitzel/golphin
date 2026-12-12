// Package autoconfigure builds an event store from a declarative config registry
// entry.
package autoconfigure

import (
	"context"
	"fmt"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/eventstore"
	estorelogging "github.com/gustavogitzel/golphin/eventstore/logging"
	estoremetrics "github.com/gustavogitzel/golphin/eventstore/metrics"
	estoretracing "github.com/gustavogitzel/golphin/eventstore/tracing"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
	serializationmetrics "github.com/gustavogitzel/golphin/serialization/metrics"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
	"github.com/gustavogitzel/golphin/serialization/transfer"
)

// NewStore builds a single event store from a config registry entry and an
// already-built persistence repository. Multiple entries are combined into one
// EventStoreRegistry by the caller. Logging and metrics middlewares are
// injected unconditionally.
func NewStore(
	ctx context.Context,
	repo eventstore.EventStreamRepository,
	priority int,
	aggregateRegistry *golphin.AggregateRegistry,
	providers serialization.Providers,
	schemaStore schemastore.SchemaStore,
	cfg config.StoreRegistryConfig,
	logger logging.Logger,
	meter metrics.Meter,
	extraMiddlewares ...eventstore.EventStoreMiddleware,
) (*eventstore.EventStore, error) {
	if cfg.ID == "" {
		return nil, fmt.Errorf("event-store: id is required")
	}
	encoding, err := serialization.ParseEncoding(cfg.Serialization.Encoding)
	if err != nil {
		return nil, fmt.Errorf("event-store %q: %w", cfg.ID, err)
	}
	provider, err := serialization.ParseProvider(cfg.Serialization.Provider)
	if err != nil {
		return nil, fmt.Errorf("event-store %q: %w", cfg.ID, err)
	}
	collectionSerializerProvider, err := providers.CollectionSerializerFor(encoding, provider)
	if err != nil {
		return nil, fmt.Errorf("event-store %q: %w", cfg.ID, err)
	}

	if cfg.Persistence.ValidateSchemaOnInit {
		if err := repo.ValidateSchema(ctx); err != nil {
			return nil, fmt.Errorf("event-store %q: validate schema: %w", cfg.ID, err)
		}
	}

	serializerMiddlewares := []serialization.CollectionSerializerMiddleware{
		schemastore.SchemaStoreCollectionSerializerMiddleware(schemaStore),
	}
	serializerMiddlewares = append(serializerMiddlewares, transfer.CollectionSerializerMiddlewares(cfg.Serialization.Compress, cfg.Serialization.Base64)...)
	serializerMiddlewares = append(serializerMiddlewares,
		serializationmetrics.TimingCollectionSerializerMiddleware(meter),
		serializationmetrics.CountingCollectionSerializerMiddleware(meter),
	)
	collectionSerializer, err := serialization.NewCollectionSerializer(
		collectionSerializerProvider,
		serializerMiddlewares...,
	)
	if err != nil {
		return nil, err
	}

	deserializerMiddlewares := []serialization.CollectionDeserializerMiddleware{
		schemastore.SchemaStoreCollectionDeserializerMiddleware(schemaStore),
	}
	deserializerMiddlewares = append(deserializerMiddlewares, transfer.CollectionDeserializerMiddlewares(cfg.Serialization.Compress, cfg.Serialization.Base64)...)
	deserializerMiddlewares = append(deserializerMiddlewares,
		serializationmetrics.TimingCollectionDeserializerMiddleware(meter),
		serializationmetrics.CountingCollectionDeserializerMiddleware(meter),
	)
	collectionDeserializer, err := serialization.NewCollectionDeserializer(
		providers.CollectionDeserializers,
		deserializerMiddlewares...,
	)
	if err != nil {
		return nil, err
	}

	accessControl, err := eventStoreAccessControl(cfg.AccessControl)
	if err != nil {
		return nil, fmt.Errorf("event-store %q: %w", cfg.ID, err)
	}

	middlewares := []eventstore.EventStoreMiddleware{
		estoretracing.TracingMiddleware(),
		estorelogging.LoggingMiddleware(logger, aggregateRegistry),
		estoremetrics.TimingMiddleware(meter, aggregateRegistry),
		estoremetrics.CountingMiddleware(meter, aggregateRegistry),
	}
	middlewares = append(middlewares, extraMiddlewares...)

	return eventstore.NewEventStore(eventstore.EventStoreConfig{
		ID:                  eventstore.EventStoreID(cfg.ID),
		Priority:            priority,
		AccessControl:       accessControl,
		Repository:          repo,
		Serializer:          collectionSerializer,
		Deserializer:        collectionDeserializer,
		AggregateRegistry:   aggregateRegistry,
		SupportedAggregates: toSet(cfg.AggregateTypes),
		Middlewares:         middlewares,
	})
}

// permissiveEventAccess returns an always read/write event store access control
// with unbounded constraints (the framework default).
func permissiveEventAccess() eventstore.EventStoreAccessControl {
	return eventstore.EventStoreAccessControl{
		Read: eventstore.EventStoreReadAccessMode{
			Policy:  eventstore.EventStoreReadAccessPolicyAlways,
			Rewrite: eventstore.EventStoreRewriteAccessMode{Policy: eventstore.EventStoreRewriteAccessPolicyNever},
		},
		Write: eventstore.EventStoreWriteAccessMode{
			Policy:      eventstore.EventStoreWriteAccessPolicyAlways,
			Constraints: eventstore.EventStoreWriteConstraints{MaxEventStreamSize: 1<<63 - 1, MaxEventStreamVersionSize: 1<<31 - 1, MaxEventStreamVersionSizeInBytes: 1<<31 - 1},
		},
	}
}

// toSet converts a slice to a set.
func toSet(values []string) map[string]struct{} {
	set := make(map[string]struct{}, len(values))
	for _, v := range values {
		set[v] = struct{}{}
	}
	return set
}
