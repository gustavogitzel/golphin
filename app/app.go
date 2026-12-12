// Package app is the golphin application bootstrap: it builds the infrastructure
// base (Kafka wiring, schema store, and the event/snapshot stores from config)
// and returns a Components struct with the primitives. The application supplies
// the domain registries (aggregate registry and serialization providers) via
// options, then composes its buses and handlers on top (constructor injection,
// no reflection or DI container).
package app

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/datadog"
	"github.com/gustavogitzel/golphin/eventstore"
	eventstoreautoconfigure "github.com/gustavogitzel/golphin/eventstore/autoconfigure"
	"github.com/gustavogitzel/golphin/health"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/messaging"
	messagingautoconfigure "github.com/gustavogitzel/golphin/messaging/autoconfigure"
	"github.com/gustavogitzel/golphin/metrics"
	prommetrics "github.com/gustavogitzel/golphin/metrics/prometheus"
	"github.com/gustavogitzel/golphin/mutex"
	mutexlogging "github.com/gustavogitzel/golphin/mutex/logging"
	mutexmetrics "github.com/gustavogitzel/golphin/mutex/metrics"
	mutexredis "github.com/gustavogitzel/golphin/mutex/redis"
	mutexredislogging "github.com/gustavogitzel/golphin/mutex/redis/logging"
	mutexredismetrics "github.com/gustavogitzel/golphin/mutex/redis/metrics"
	relaypostgres "github.com/gustavogitzel/golphin/relay/postgres"
	"github.com/gustavogitzel/golphin/serialization"
	avro "github.com/gustavogitzel/golphin/serialization/avro"
	json "github.com/gustavogitzel/golphin/serialization/json"
	"github.com/gustavogitzel/golphin/serialization/protobuf"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
	schemadynamo "github.com/gustavogitzel/golphin/serialization/schemastore/dynamo"
	schemalogging "github.com/gustavogitzel/golphin/serialization/schemastore/logging"
	schemametrics "github.com/gustavogitzel/golphin/serialization/schemastore/metrics"
	schemapg "github.com/gustavogitzel/golphin/serialization/schemastore/postgresql"
	schemas3 "github.com/gustavogitzel/golphin/serialization/schemastore/s3"
	schemascylla "github.com/gustavogitzel/golphin/serialization/schemastore/scylla"
	"github.com/gustavogitzel/golphin/snapshotstore"
	snapshotstoreautoconfigure "github.com/gustavogitzel/golphin/snapshotstore/autoconfigure"
	"github.com/gustavogitzel/golphin/snapshotter"
	"github.com/gustavogitzel/golphin/storage"
	prom "github.com/prometheus/client_golang/prometheus"
)

// Options holds the application-supplied domain registries.
type Options struct {
	AggregateRegistry *golphin.AggregateRegistry
	avroRegistry      *avro.ConverterRegistry
	jsonRegistry      *json.ConverterRegistry
	protobufRegistry  *protobuf.ConverterRegistry
	providers         serialization.Providers
	Logger            logging.Logger
	Meter             metrics.Meter
	metricsHandler    http.Handler
	mux               golphin.Mux
	datadogService    string

	errorHandlerDecorators []func(*messaging.ErrorHandlerRegistryConfig)
}

// Option configures the bootstrap.
type Option func(*Options) error

// WithAggregateRegistry supplies the aggregate registry.
func WithAggregateRegistry(r *golphin.AggregateRegistry) Option {
	return func(o *Options) error {
		o.AggregateRegistry = r
		return nil
	}
}

// WithAvro supplies the Avro converter registry. The bootstrap derives the
// serialization providers (serializer, deserializer, collection and schema
// compatibility) from it. It may be combined with WithJackson to publish
// Avro events and Jackson commands from the same application.
func WithAvro(r *avro.ConverterRegistry) Option {
	return func(o *Options) error {
		o.avroRegistry = r
		return nil
	}
}

// WithJackson supplies the Jackson converter registry. The bootstrap derives the
// serialization providers from it. It may be combined with WithAvro to publish
// Avro events and Jackson commands from the same application.
func WithJackson(r *json.ConverterRegistry) Option {
	return func(o *Options) error {
		o.jsonRegistry = r
		return nil
	}
}

// WithProtobuf supplies the Protobuf converter registry. The bootstrap derives
// the serialization providers from it. It may be combined with WithAvro and
// WithJackson to mix serialization technologies per store/bus/publisher.
func WithProtobuf(r *protobuf.ConverterRegistry) Option {
	return func(o *Options) error {
		o.protobufRegistry = r
		return nil
	}
}

// WithLogger supplies the logging facade injected into the buses. Defaults to
// logging.Noop (the buses still inject logging, it just discards).
func WithLogger(l logging.Logger) Option {
	return func(o *Options) error {
		o.Logger = l
		return nil
	}
}

// WithMeter supplies the metrics facade injected into the buses. Defaults to
// metrics.Noop (the buses still inject metrics, it just discards).
func WithMeter(m metrics.Meter) Option {
	return func(o *Options) error {
		o.Meter = m
		return nil
	}
}

// WithPrometheus configures the metrics backend as Prometheus: it builds a
// dedicated registry and meter and exposes the /metrics endpoint on the
// bootstrap mux. Use WithMeter instead when the backend or the scrape endpoint
// is managed outside the bootstrap.
func WithPrometheus() Option {
	return func(o *Options) error {
		registry := prom.NewRegistry()
		registry.MustRegister(prom.NewGoCollector())
		registry.MustRegister(prom.NewProcessCollector(prom.ProcessCollectorOpts{}))
		o.Meter = prommetrics.NewMeter(registry)
		o.metricsHandler = prommetrics.Handler(registry)
		return nil
	}
}

// WithMux supplies the HTTP mux the bootstrap registers its endpoints (/metrics,
// /health) onto. When omitted, the bootstrap builds a Datadog-traced mux
// (datadog.NewServeMux) as the default. Inject your own mux/router to keep
// control of the HTTP surface — the infrastructure clients (Postgres, Kafka,
// Redis, AWS) stay Datadog-instrumented either way; only the per-route HTTP
// tracing becomes your responsibility (use your router's dd-trace contrib or
// datadog.WrapHandler).
func WithMux(mux golphin.Mux) Option {
	return func(o *Options) error {
		o.mux = mux
		return nil
	}
}

// WithDatadog enables Datadog instrumentation of the infrastructure clients
// (PostgreSQL, Kafka, AWS S3/DynamoDB/SNS/SQS and Redis) for the given service
// name. The dd-trace-go global tracer must also be started for spans to be
// reported — the example does this in internal/observability. Without this
// option every client is built plain and the framework stays Datadog-agnostic.
func WithDatadog(service string) Option {
	return func(o *Options) error {
		o.datadogService = service
		return nil
	}
}

// WithErrorHandlers registers per-type message error handlers on every
// subscriber built by the bootstrap. Use it to map domain error types to a
// retry / ignore / publish policy via the generic messaging API, since the
// framework cannot resolve those types from YAML. The YAML `error-handlers`
// block only configures the default (catch-all) handler.
// Example:
//
//	app.Bootstrap(ctx, cfg,
//		app.WithErrorHandlers(func(r *messaging.ErrorHandlerRegistryConfig) {
//			r.Ignore[eventstore.EventStoreOptimisticConcurrencyError](
//				5, backoff.Fibonacci(1*time.Second, 30*time.Second), false)
//		}),
//	)
func WithErrorHandlers(decorators ...func(*messaging.ErrorHandlerRegistryConfig)) Option {
	return func(o *Options) error {
		o.errorHandlerDecorators = append(o.errorHandlerDecorators, decorators...)
		return nil
	}
}

// Components holds the bootstrapped infrastructure primitives, ready for the
// application to compose its buses and handlers on top.
type Components struct {
	Config            config.Config
	Mux               golphin.Mux
	Wiring            messagingautoconfigure.Wiring
	AggregateRegistry *golphin.AggregateRegistry
	Providers         serialization.Providers
	SchemaStore       schemastore.SchemaStore
	EventStore        *eventstore.EventStoreRegistry
	SnapshotStore     *snapshotstore.SnapshotStoreRegistry
	Snapshotter       *snapshotter.Snapshotter
	Mutex             *mutex.Mutex
	Logger            logging.Logger
	Meter             metrics.Meter

	datasources                *storage.Datasources // internal datasources, released by Close
	postgresPool               storage.Pool         // PostgreSQL pool (nil when not configured), for relay outbox stores
	snapshotThresholdFactories map[string]func(int) (snapshotter.Threshold, error)
	metricsHandler             http.Handler
	healthHandler              http.Handler
}

// MetricsHandler returns the /metrics HTTP handler (Prometheus), or nil when
// Prometheus is not configured. Register it on your own router if you did not
// use the bootstrap mux.
func (c *Components) MetricsHandler() http.Handler { return c.metricsHandler }

// HealthHandler returns the /health/live + /health/ready HTTP handler. Register
// it on your own router if you did not use the bootstrap mux.
func (c *Components) HealthHandler() http.Handler { return c.healthHandler }

// Bootstrap builds the infrastructure base from config and the supplied domain
// registries: Kafka wiring, schema store, and the event/snapshot stores. The
// PostgreSQL datasource is provisioned only when golphin.postgres.url is set
// (required by any r2dbc store); the AWS/Scylla backends build their own
// clients/sessions from their per-store config. All owned datasources are
// released by Components.Close.
func Bootstrap(ctx context.Context, cfg config.Config, opts ...Option) (*Components, error) {
	o := &Options{}
	for _, opt := range opts {
		if err := opt(o); err != nil {
			return nil, err
		}
	}
	if o.AggregateRegistry == nil {
		return nil, fmt.Errorf("golphin/app: aggregate registry is required")
	}

	if o.datadogService != "" {
		datadog.Enable(o.datadogService)
	}

	providers, err := deriveProviders(o)
	if err != nil {
		return nil, err
	}

	logger := o.Logger
	if logger == nil {
		logger = logging.Noop
	}
	meter := o.Meter
	if meter == nil {
		meter = metrics.Noop
	}

	wiring, err := messagingautoconfigure.NewWiring(ctx, cfg.MessagingConfigs(), logger, meter)
	if err != nil {
		return nil, err
	}
	if len(o.errorHandlerDecorators) > 0 {
		wiring.WithErrorHandlers(o.errorHandlerDecorators...)
	}

	datasources := &storage.Datasources{}
	var db storage.Querier
	var pool storage.Pool
	if cfg.Golphin.Postgres.URL != "" {
		p, err := storage.NewPool(ctx, cfg.Golphin.Postgres.URL)
		if err != nil {
			_ = wiring.Close()
			return nil, err
		}
		datasources.Add(p.Close)
		db = p
		pool = p
	}

	schemaStore, err := newSchemaStore(ctx, db, datasources, cfg.Golphin.SchemaStoreConfig(), providers, logger, meter)
	if err != nil {
		datasources.Close()
		_ = wiring.Close()
		return nil, err
	}

	eventStore, err := buildEventStoreRegistry(ctx, db, pool, datasources, o.AggregateRegistry, providers, schemaStore, cfg, logger, meter)
	if err != nil {
		datasources.Close()
		_ = wiring.Close()
		return nil, err
	}
	snapshotStore, err := buildSnapshotStoreRegistry(ctx, db, pool, datasources, o.AggregateRegistry, providers, schemaStore, cfg, logger, meter)
	if err != nil {
		datasources.Close()
		_ = wiring.Close()
		return nil, err
	}
	mutexInstance, err := buildMutex(cfg.Golphin.Mutex, logger, meter)
	if err != nil {
		datasources.Close()
		_ = wiring.Close()
		return nil, err
	}

	mux := o.mux
	if mux == nil {
		mux = datadog.NewServeMux()
	}
	if o.metricsHandler != nil {
		mux.Handle("/metrics", o.metricsHandler)
	}
	// Structured health checks: readiness probes the provisioned dependencies
	// (Postgres pool, Redis lock backend). Kafka/schema registry are added later
	// — they degrade gracefully and have no trivial ping.
	healthChecks := health.New()
	if pool != nil {
		healthChecks.Add(health.Named("postgres", pool.Ping))
	}
	if mutexInstance != nil {
		healthChecks.Add(health.Named("redis", mutexInstance.Ping))
	}
	healthChecks.Register(mux)
	return &Components{
		Config:                     cfg,
		Mux:                        mux,
		Wiring:                     wiring,
		AggregateRegistry:          o.AggregateRegistry,
		Providers:                  providers,
		SchemaStore:                schemaStore,
		EventStore:                 eventStore,
		SnapshotStore:              snapshotStore,
		Mutex:                      mutexInstance,
		Logger:                     logger,
		Meter:                      meter,
		datasources:                datasources,
		postgresPool:               pool,
		snapshotThresholdFactories: map[string]func(int) (snapshotter.Threshold, error){},
		metricsHandler:             o.metricsHandler,
		healthHandler:              healthChecks.Handler(),
	}, nil
}

// deriveProviders resolves the serialization providers from the supplied
// converter registries (Avro, Jackson and/or Protobuf). The first registry
// becomes the primary (collection + compatibility, for store persistence and
// the schema store); the others contribute their value and collection providers
// (for messaging and secondary stores).
func deriveProviders(o *Options) (serialization.Providers, error) {
	var providers serialization.Providers
	hasPrimary := false

	if o.avroRegistry != nil {
		providers = avro.NewProviders(o.avroRegistry)
		hasPrimary = true
	}
	if o.jsonRegistry != nil {
		if !hasPrimary {
			providers = json.NewProviders(o.jsonRegistry)
			hasPrimary = true
		} else {
			providers = providers.MergeValue(json.NewProviders(o.jsonRegistry))
		}
	}
	if o.protobufRegistry != nil {
		if !hasPrimary {
			providers = protobuf.NewProviders(o.protobufRegistry)
			hasPrimary = true
		} else {
			providers = providers.MergeValue(protobuf.NewProviders(o.protobufRegistry))
		}
	}

	if !hasPrimary {
		return serialization.Providers{}, fmt.Errorf("golphin/app: serialization converters are required (WithAvro, WithJackson or WithProtobuf)")
	}
	return providers, nil
}

// Close releases the bootstrap resources.
func (c *Components) Close() {
	if c.datasources != nil {
		c.datasources.Close()
	}
	if c.Wiring != nil {
		_ = c.Wiring.Close()
	}
}

func newSchemaStore(ctx context.Context, db storage.Querier, ds *storage.Datasources, cfg *config.SchemaStoreConfig, providers serialization.Providers, logger logging.Logger, meter metrics.Meter) (schemastore.SchemaStore, error) {
	if cfg == nil || cfg.Backend() == "" {
		// Schema store is optional: without a configured backend no schema is
		// registered .
		return nil, nil
	}
	repo, err := newSchemaRepository(ctx, db, ds, cfg)
	if err != nil {
		return nil, err
	}
	if cfg.ValidateSchemaOnInit {
		if err := repo.ValidateSchema(ctx); err != nil {
			return nil, err
		}
	}
	checker := providers.Compatibility
	return schemastore.NewSchemaStore(repo, serialization.NewSchemaCompatibilityChecker([]serialization.SchemaCompatibilityProvider{checker}),
		schemastore.WithRegisterMiddleware(schemalogging.LoggingRegisterMiddleware(logger)),
		schemastore.WithRegisterMiddleware(schemametrics.TimingRegisterMiddleware(meter)),
		schemastore.WithRegisterMiddleware(schemametrics.CountingRegisterMiddleware(meter)),
		schemastore.WithGetMiddleware(schemalogging.LoggingGetMiddleware(logger)),
		schemastore.WithGetMiddleware(schemametrics.TimingGetMiddleware(meter)),
		schemastore.WithGetMiddleware(schemametrics.CountingGetMiddleware(meter)),
	)
}

// newSchemaRepository builds the schema repository for a schema-store config,
// dispatching on the configured backend.
func newSchemaRepository(ctx context.Context, db storage.Querier, ds *storage.Datasources, cfg *config.SchemaStoreConfig) (schemastore.SchemaRepository, error) {
	switch cfg.Backend() {
	case "r2dbc":
		if db == nil {
			return nil, fmt.Errorf("golphin/app: schema-store backend r2dbc requires golphin.postgres.url")
		}
		tableName := cfg.R2dbc.Postgresql.TableName
		if tableName == "" {
			return nil, fmt.Errorf("golphin/app: schema-store.r2dbc.postgresql.table-name is required")
		}
		return schemapg.NewRepository(db, tableName), nil
	case "s3":
		s3cfg := cfg.AWS.S3
		if s3cfg == nil {
			return nil, fmt.Errorf("golphin/app: schema-store.aws.s3 is required")
		}
		if s3cfg.BucketName == "" {
			return nil, fmt.Errorf("golphin/app: schema-store.aws.s3.bucket-name is required")
		}
		client, err := storage.NewS3Client(ctx, s3cfg.Region, s3cfg.EndpointOverride)
		if err != nil {
			return nil, fmt.Errorf("golphin/app: schema-store.aws.s3: %w", err)
		}
		return schemas3.NewRepository(client, s3cfg.BucketName, s3cfg.KeyPrefix), nil
	case "dynamo":
		dcfg := cfg.AWS.Dynamo
		if dcfg == nil {
			return nil, fmt.Errorf("golphin/app: schema-store.aws.dynamo is required")
		}
		if dcfg.TableName == "" {
			return nil, fmt.Errorf("golphin/app: schema-store.aws.dynamo.table-name is required")
		}
		client, err := storage.NewDynamoClient(ctx, dcfg.Region, dcfg.EndpointOverride)
		if err != nil {
			return nil, fmt.Errorf("golphin/app: schema-store.aws.dynamo: %w", err)
		}
		return schemadynamo.NewRepository(client, dcfg.TableName), nil
	case "scylla":
		scfg := cfg.Scylla
		if scfg == nil {
			return nil, fmt.Errorf("golphin/app: schema-store.scylla is required")
		}
		if len(scfg.Hosts) == 0 {
			return nil, fmt.Errorf("golphin/app: schema-store.scylla.hosts is required")
		}
		if scfg.TableName == "" {
			return nil, fmt.Errorf("golphin/app: schema-store.scylla.table-name is required")
		}
		session, err := storage.NewScyllaSession(scfg.Hosts, scfg.KeyspaceName)
		if err != nil {
			return nil, fmt.Errorf("golphin/app: schema-store.scylla: %w", err)
		}
		if ds != nil {
			ds.Add(session.Close)
		}
		return schemascylla.NewRepository(session, scfg.TableName), nil
	default:
		return nil, fmt.Errorf("golphin/app: schema-store backend %q not implemented", cfg.Backend())
	}
}

func buildEventStoreRegistry(
	ctx context.Context,
	db storage.Querier,
	pool storage.Pool,
	ds *storage.Datasources,
	aggregateRegistry *golphin.AggregateRegistry,
	providers serialization.Providers,
	schemaStore schemastore.SchemaStore,
	cfg config.Config,
	logger logging.Logger,
	meter metrics.Meter,
) (*eventstore.EventStoreRegistry, error) {
	entries := cfg.Golphin.EventStore.Registry
	if len(entries) == 0 {
		return nil, nil
	}
	stores := make([]*eventstore.EventStore, 0, len(entries))
	for i, rc := range entries {
		repo, err := eventstoreautoconfigure.NewRepository(ctx, rc, db, ds)
		if err != nil {
			return nil, err
		}
		var extra []eventstore.EventStoreMiddleware
		if pool != nil && cfg.Golphin.EventRelay.Enabled && rc.Persistence.Backend() == "r2dbc" {
			extra = append(extra, eventstore.EventStoreMiddleware{
				AppendToStream: relaypostgres.NewOutboxAppendMiddleware(pool, eventOutboxTable(cfg)),
			})
		}
		store, err := eventstoreautoconfigure.NewStore(ctx, repo, i, aggregateRegistry, providers, schemaStore, rc, logger, meter, extra...)
		if err != nil {
			return nil, err
		}
		stores = append(stores, store)
	}
	return eventstore.NewEventStoreRegistry(eventstore.EventStoreRegistryConfig{
		AggregateRegistry: aggregateRegistry,
		EventStores:       stores,
	})
}

func buildSnapshotStoreRegistry(
	ctx context.Context,
	db storage.Querier,
	pool storage.Pool,
	ds *storage.Datasources,
	aggregateRegistry *golphin.AggregateRegistry,
	providers serialization.Providers,
	schemaStore schemastore.SchemaStore,
	cfg config.Config,
	logger logging.Logger,
	meter metrics.Meter,
) (*snapshotstore.SnapshotStoreRegistry, error) {
	entries := cfg.Golphin.SnapshotStore.Registry
	if len(entries) == 0 {
		return nil, nil
	}
	stores := make([]*snapshotstore.SnapshotStore, 0, len(entries))
	for i, rc := range entries {
		repo, err := snapshotstoreautoconfigure.NewRepository(ctx, rc, db, ds)
		if err != nil {
			return nil, err
		}
		var extra []snapshotstore.SnapshotStoreMiddleware
		if pool != nil && cfg.Golphin.SnapshotRelay.Enabled && rc.Persistence.Backend() == "r2dbc" {
			extra = append(extra, snapshotstore.SnapshotStoreMiddleware{
				SaveSnapshot: relaypostgres.NewSnapshotOutboxAppendMiddleware(pool, snapshotOutboxTable(cfg)),
			})
		}
		store, err := snapshotstoreautoconfigure.NewStore(ctx, repo, i, aggregateRegistry, providers, schemaStore, rc, logger, meter, extra...)
		if err != nil {
			return nil, err
		}
		stores = append(stores, store)
	}
	return snapshotstore.NewSnapshotStoreRegistry(snapshotstore.SnapshotStoreRegistryConfig{
		AggregateRegistry: aggregateRegistry,
		SnapshotStores:    stores,
	})
}

// eventOutboxTable resolves the event relay outbox table name, defaulting to
// "event_outbox".
func eventOutboxTable(cfg config.Config) string {
	if p := cfg.Golphin.EventRelay.Persistence.R2dbc; p != nil && p.Postgresql.TableName != "" {
		return p.Postgresql.TableName
	}
	return "event_outbox"
}

// snapshotOutboxTable resolves the snapshot relay outbox table name, defaulting
// to "snapshot_outbox".
func snapshotOutboxTable(cfg config.Config) string {
	if p := cfg.Golphin.SnapshotRelay.Persistence.R2dbc; p != nil && p.Postgresql.TableName != "" {
		return p.Postgresql.TableName
	}
	return "snapshot_outbox"
}

// buildMutex builds the distributed mutex from config (Redis/RedLock) with
// logging and metrics decorators injected at both the connection (Redis) and
// lock (Mutex) levels. It returns nil when no mutex is configured.
func buildMutex(cfg config.MutexConfig, logger logging.Logger, meter metrics.Meter) (*mutex.Mutex, error) {
	if cfg.Client == "" {
		return nil, nil
	}
	if cfg.Client != "redis" {
		return nil, fmt.Errorf("golphin/app: mutex client %q not implemented (only redis)", cfg.Client)
	}
	if cfg.Redis.ServicePrefix == "" {
		return nil, fmt.Errorf("golphin/app: mutex.redis.service-prefix is required")
	}
	consistency, err := parseConsistencyLevel(cfg.Redis.ConsistencyLevel)
	if err != nil {
		return nil, fmt.Errorf("golphin/app: mutex.redis.consistency-level: %w", err)
	}
	commandTimeout, err := durationOrDefault(cfg.Redis.CommandTimeout, time.Second)
	if err != nil {
		return nil, fmt.Errorf("golphin/app: mutex.redis.command-timeout: %w", err)
	}
	socketTimeout, err := durationOrDefault(cfg.Redis.SocketTimeout, 2*time.Second)
	if err != nil {
		return nil, fmt.Errorf("golphin/app: mutex.redis.socket-timeout: %w", err)
	}
	if len(cfg.Redis.Addresses) == 0 {
		return nil, fmt.Errorf("golphin/app: mutex.redis.addresses is required")
	}

	connections := make([]mutexredis.RedisConnection, 0, len(cfg.Redis.Addresses))
	for _, addr := range cfg.Redis.Addresses {
		conn, err := mutexredis.NewRedisConnection(mutexredis.RedisConnectionConfig{
			Address:        addr,
			SocketTimeout:  socketTimeout,
			CommandTimeout: commandTimeout,
			Middlewares: []mutexredis.RedisMiddleware{
				mutexredislogging.LoggingMiddleware(logger),
				mutexredismetrics.CountingMiddleware(meter),
				mutexredismetrics.TimingMiddleware(meter),
			},
		})
		if err != nil {
			return nil, fmt.Errorf("golphin/app: mutex.redis address %q: %w", addr, err)
		}
		connections = append(connections, conn)
	}

	lock, err := mutexredis.NewRedLock(mutexredis.RedLockConfig{
		ServicePrefix:    cfg.Redis.ServicePrefix,
		ConsistencyLevel: consistency,
		Connections:      connections,
	})
	if err != nil {
		return nil, fmt.Errorf("golphin/app: mutex.redis: %w", err)
	}
	return mutex.NewMutex(mutex.MutexConfig{
		Lock: lock,
		Middlewares: []mutex.MutexMiddleware{
			mutexlogging.LoggingMiddleware(logger),
			mutexmetrics.TimingMiddleware(meter),
			mutexmetrics.CountingMiddleware(meter),
		},
	})
}

// parseConsistencyLevel maps the config string to a RedLock consistency level.
func parseConsistencyLevel(value string) (mutexredis.ConsistencyLevel, error) {
	switch value {
	case "all", "ALL":
		return mutexredis.All, nil
	case "quorum", "QUORUM":
		return mutexredis.Quorum, nil
	default:
		return 0, fmt.Errorf("unknown consistency level %q (use all or quorum)", value)
	}
}

// durationOrDefault parses a duration string, falling back to def when empty.
func durationOrDefault(value string, def time.Duration) (time.Duration, error) {
	if value == "" {
		return def, nil
	}
	return time.ParseDuration(value)
}
