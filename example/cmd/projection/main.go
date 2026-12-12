// Command projection is the standalone projection deployment: it runs the
// order-summary read model (folding the global ordered event store into the
// order_summary table, checkpointing progress) and exposes the projection admin
// endpoints (replay + status). It polls the event store directly — no messaging.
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
	"github.com/gustavogitzel/golphin/eventstore"
	orderavro "github.com/gustavogitzel/golphin/example/internal/adapters/avro/order"
	"github.com/gustavogitzel/golphin/example/internal/domain"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/example/internal/observability"
	orderprojection "github.com/gustavogitzel/golphin/example/internal/projection"
	projectionendpoints "github.com/gustavogitzel/golphin/projection/endpoints"
	projectionpostgres "github.com/gustavogitzel/golphin/projection/postgres"
)

// eventStreamTable is the primary event store table the projection polls. It
// mirrors the event-store persistence table name in config.yaml.
const eventStreamTable = "order_event_stream"

// checkpointTable is the projection checkpoint table (migration 003).
const checkpointTable = "projection_checkpoint"

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	stopDatadog := datadog.Start("projection")
	defer stopDatadog()

	logger := observability.NewLogger("projection")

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
		golphinapp.WithDatadog("projection"),
	)
	if err != nil {
		log.Fatalf("bootstrap: %v", err)
	}
	defer comp.Close()

	// The primary event store, for deserializing the raw stream versions.
	store, err := comp.EventStore.Get(eventstore.EventStoreID("primary"))
	if err != nil {
		log.Fatalf("event store: %v", err)
	}

	source := projectionpostgres.NewSource(comp.Postgres(), eventStreamTable)
	checkpoints := projectionpostgres.NewStore(comp.Postgres(), checkpointTable)
	manager, err := comp.NewProjectionManager[orderdomain.OrderID, orderdomain.OrderEvent](
		source,
		store,
		checkpoints,
		func(s string) orderdomain.OrderID { return orderdomain.OrderID(s) },
	)
	if err != nil {
		log.Fatalf("projection manager: %v", err)
	}

	// Register the order-summary projection with its reset callback (replay).
	summaryStore := orderprojection.NewSummaryStore(comp.Postgres())
	orderSummary := orderprojection.NewOrderSummaryProjection(summaryStore)
	manager.Register("order-summary", orderSummary, summaryStore.Reset)

	// Admin endpoints (replay + status).
	projectionendpoints.NewEndpoints(manager).Register(comp.Mux)

	logger.Info("projection started")
	if err := manager.Start(ctx); err != nil {
		log.Fatalf("projection start: %v", err)
	}
	defer func() { _ = manager.Stop(context.Background()) }()

	srv := &http.Server{Addr: envOr("HTTP_ADDR", ":8087"), Handler: comp.Mux}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	logger.Info("projection listening", "addr", srv.Addr)
	select {
	case err := <-errCh:
		log.Fatalf("http: %v", err)
	case <-ctx.Done():
	}
}
