// Command internalizer consumes event stream versions from Kafka and appends
// them to the event store, swallowing concurrency errors so replay is
// idempotent. It persists streams published by the write side (async
// persistence), decoupled from the command handling. All infrastructure is wired
// here from config.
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
	orderavro "github.com/gustavogitzel/golphin/example/internal/adapters/avro/order"
	orderupstream "github.com/gustavogitzel/golphin/example/internal/adapters/services/upstream/order"
	"github.com/gustavogitzel/golphin/example/internal/domain"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/example/internal/observability"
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

	stopDatadog := datadog.Start("internalizer")
	defer stopDatadog()

	logger := observability.NewLogger("internalizer")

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
		golphinapp.WithDatadog("internalizer"),
	)
	if err != nil {
		log.Fatalf("bootstrap: %v", err)
	}
	defer comp.Close()

	// Event bus: re-publishes the internalized events (tagged with
	// "internalized"="true") downstream.
	eventHandlers, err := eventbus.NewEventHandlerRegistry()
	if err != nil {
		log.Fatalf("event handler registry: %v", err)
	}
	eventBus, err := comp.NewEventBus(ctx, eventHandlers)
	if err != nil {
		log.Fatalf("event bus: %v", err)
	}

	// Event stream consumer → persist to the event store (idempotent) + re-publish
	// each event tagged "internalized"="true".
	streamHandlers, err := eventbus.NewEventStreamHandlerRegistry[orderdomain.OrderID, orderdomain.OrderEvent](
		eventbus.WithDefaultStreamHandler(orderupstream.NewInternalizerEventStreamHandler(comp.EventStore, eventBus)),
	)
	if err != nil {
		log.Fatalf("event stream handler registry: %v", err)
	}
	consumer, err := comp.NewConsumer(
		comp.ConsumeEventStreams[orderdomain.OrderID, orderdomain.OrderEvent](streamHandlers),
	)
	if err != nil {
		log.Fatalf("consumer: %v", err)
	}

	logger.Info("internalizer started")
	if err := consumer.Start(ctx); err != nil {
		log.Fatalf("consumer start: %v", err)
	}
	defer func() { _ = consumer.Stop(context.Background()) }()

	// Metrics endpoint (Prometheus) — the mux only carries /metrics here.
	metricsSrv := &http.Server{Addr: envOr("METRICS_ADDR", ":8083"), Handler: comp.Mux}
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
