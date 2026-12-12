// Package autoconfigure builds a snapshot store from a declarative config
// registry entry.
package autoconfigure

import (
	"context"
	"fmt"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
	serializationmetrics "github.com/gustavogitzel/golphin/serialization/metrics"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
	"github.com/gustavogitzel/golphin/serialization/transfer"
	"github.com/gustavogitzel/golphin/snapshotstore"
	snaplogging "github.com/gustavogitzel/golphin/snapshotstore/logging"
	snapmetrics "github.com/gustavogitzel/golphin/snapshotstore/metrics"
)

// NewStore builds a single snapshot store from a config registry entry and an
// already-built persistence repository. Multiple entries are combined into one
// SnapshotStoreRegistry by the caller. Logging and metrics middlewares are
// injected unconditionally.
func NewStore(
	ctx context.Context,
	repo snapshotstore.SnapshotRepository,
	priority int,
	aggregateRegistry *golphin.AggregateRegistry,
	providers serialization.Providers,
	schemaStore schemastore.SchemaStore,
	cfg config.StoreRegistryConfig,
	logger logging.Logger,
	meter metrics.Meter,
	extraMiddlewares ...snapshotstore.SnapshotStoreMiddleware,
) (*snapshotstore.SnapshotStore, error) {
	if cfg.ID == "" {
		return nil, fmt.Errorf("snapshot-store: id is required")
	}
	if err := cfg.Serialization.ValidateAvroBinary(); err != nil {
		return nil, fmt.Errorf("snapshot-store %q: %w", cfg.ID, err)
	}

	if cfg.Persistence.ValidateSchemaOnInit {
		if err := repo.ValidateSchema(ctx); err != nil {
			return nil, fmt.Errorf("snapshot-store %q: validate schema: %w", cfg.ID, err)
		}
	}

	serializerMiddlewares := []serialization.SerializerMiddleware{
		schemastore.SchemaStoreSerializerMiddleware(schemaStore),
	}
	serializerMiddlewares = append(serializerMiddlewares, transfer.SerializerMiddlewares(cfg.Serialization.Compress, cfg.Serialization.Base64)...)
	serializerMiddlewares = append(serializerMiddlewares,
		serializationmetrics.TimingSerializerMiddleware(meter),
		serializationmetrics.CountingSerializerMiddleware(meter),
	)
	serializerProvider, err := providers.SerializerFor(serialization.BINARY, serialization.AVRO)
	if err != nil {
		return nil, err
	}
	serializer, err := serialization.NewSerializer(
		serializerProvider,
		serializerMiddlewares...,
	)
	if err != nil {
		return nil, err
	}

	deserializerMiddlewares := []serialization.DeserializerMiddleware{
		schemastore.SchemaStoreDeserializerMiddleware(schemaStore),
	}
	deserializerMiddlewares = append(deserializerMiddlewares, transfer.DeserializerMiddlewares(cfg.Serialization.Compress, cfg.Serialization.Base64)...)
	deserializerMiddlewares = append(deserializerMiddlewares,
		serializationmetrics.TimingDeserializerMiddleware(meter),
		serializationmetrics.CountingDeserializerMiddleware(meter),
	)
	deserializer, err := serialization.NewDeserializer(
		providers.Deserializers,
		deserializerMiddlewares...,
	)
	if err != nil {
		return nil, err
	}

	accessControl, err := snapshotStoreAccessControl(cfg.AccessControl)
	if err != nil {
		return nil, fmt.Errorf("snapshot-store %q: %w", cfg.ID, err)
	}

	middlewares := []snapshotstore.SnapshotStoreMiddleware{
		snaplogging.LoggingMiddleware(logger, aggregateRegistry),
		snapmetrics.TimingMiddleware(meter, aggregateRegistry),
		snapmetrics.CountingMiddleware(meter, aggregateRegistry),
	}
	middlewares = append(middlewares, extraMiddlewares...)

	return snapshotstore.NewSnapshotStore(snapshotstore.SnapshotStoreConfig{
		ID:                  snapshotstore.SnapshotStoreID(cfg.ID),
		Priority:            priority,
		AccessControl:       accessControl,
		Repository:          repo,
		Serializer:          serializer,
		Deserializer:        deserializer,
		AggregateRegistry:   aggregateRegistry,
		SupportedAggregates: toSet(cfg.AggregateTypes),
		Middlewares:         middlewares,
	})
}

// permissiveSnapshotAccess returns an always read/write snapshot store access
// control (the framework default).
func permissiveSnapshotAccess() snapshotstore.SnapshotStoreAccessControl {
	return snapshotstore.SnapshotStoreAccessControl{
		Read: snapshotstore.SnapshotStoreReadAccessMode{
			Policy:  snapshotstore.SnapshotStoreReadAccessPolicyAlways,
			Rewrite: snapshotstore.SnapshotStoreRewriteAccessMode{Policy: snapshotstore.SnapshotStoreRewriteAccessPolicyNever},
		},
		Write: snapshotstore.SnapshotStoreWriteAccessMode{
			Policy: snapshotstore.SnapshotStoreWriteAccessPolicyAlways,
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
