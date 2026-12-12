// Command event-relay is the standalone event relay deployment: it reads the
// event_outbox (written by the writer's event-store append in the same
// transaction) and publishes the stream versions and individual events to Kafka,
// then deletes the processed outbox rows. It mirrors the collector it replaces —
// the writer only persists when event-relay is enabled, and this process is the
// single publisher.
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	golphinapp "github.com/gustavogitzel/golphin/app"
	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/datadog"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/eventstore"
	orderavro "github.com/gustavogitzel/golphin/example/internal/adapters/avro/order"
	"github.com/gustavogitzel/golphin/example/internal/domain"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/example/internal/observability"
	"github.com/gustavogitzel/golphin/relay"
	relayeventstream "github.com/gustavogitzel/golphin/relay/eventstream"
	relaypostgres "github.com/gustavogitzel/golphin/relay/postgres"
)

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	stopDatadog := datadog.Start("event-relay")
	defer stopDatadog()

	logger := observability.NewLogger("event-relay")

	cfg, err := config.Load(envOr("GOLPHIN_CONFIG", "config.yaml"))
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	aggregateRegistry, err := domain.NewAggregateRegistry()
	if err != nil {
		log.Fatalf("aggregate registry: %v", err)
	}
	avroConverters, err := orderavro.NewAvroConverterRegistry()
	if err != nil {
		log.Fatalf("avro converters: %v", err)
	}
	comp, err := golphinapp.Bootstrap(ctx, cfg,
		golphinapp.WithAggregateRegistry(aggregateRegistry),
		golphinapp.WithAvro(avroConverters),
		golphinapp.WithLogger(logger),
		golphinapp.WithPrometheus(),
		golphinapp.WithDatadog("event-relay"),
	)
	if err != nil {
		log.Fatalf("bootstrap: %v", err)
	}
	defer comp.Close()

	// The single (postgres) event store, for deserialization.
	store, err := comp.EventStore.Get(eventstore.EventStoreID("primary"))
	if err != nil {
		log.Fatalf("event store: %v", err)
	}

	// Buses (publish → Kafka).
	eventHandlers, err := eventbus.NewEventHandlerRegistry()
	if err != nil {
		log.Fatalf("event handler registry: %v", err)
	}
	eventBus, err := comp.NewEventBus(ctx, eventHandlers)
	if err != nil {
		log.Fatalf("event bus: %v", err)
	}
	streamHandlers, err := eventbus.NewEventStreamHandlerRegistry[orderdomain.OrderID, orderdomain.OrderEvent]()
	if err != nil {
		log.Fatalf("event stream handler registry: %v", err)
	}
	streamBus, err := comp.NewEventStreamBus[orderdomain.OrderID, orderdomain.OrderEvent](ctx, streamHandlers)
	if err != nil {
		log.Fatalf("event stream bus: %v", err)
	}

	handler := relayeventstream.Handler(
		store,
		streamBus,
		eventBus,
		func(s string) orderdomain.OrderID { return orderdomain.OrderID(s) },
	)

	outbox := relaypostgres.NewStore(comp.Postgres(), "event_outbox")
	relayInstance, err := comp.NewRelay(relay.Config{
		Store:      outbox,
		Handler:    handler,
		NumWorkers: cfg.Golphin.EventRelay.Workers,
		BatchSize:  cfg.Golphin.EventRelay.BatchSize,
	})
	if err != nil {
		log.Fatalf("relay: %v", err)
	}

	logger.Info("event relay started")
	if err := relayInstance.Start(ctx); err != nil {
		log.Fatalf("relay start: %v", err)
	}
	defer func() { _ = relayInstance.Stop(context.Background()) }()

	metricsSrv := &http.Server{Addr: envOr("METRICS_ADDR", ":8085"), Handler: comp.Mux}
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("metrics server: %v", err)
		}
	}()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = metricsSrv.Shutdown(shutdownCtx)
	}()

	<-ctx.Done()
}
