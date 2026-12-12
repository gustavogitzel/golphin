// Command snapshot-relay is the standalone snapshot relay deployment: it reads
// the snapshot_outbox (written by the writer's snapshot-store save in the same
// transaction) and publishes the snapshots to Kafka, then deletes the processed
// rows.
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
	orderavro "github.com/gustavogitzel/golphin/example/internal/adapters/avro/order"
	"github.com/gustavogitzel/golphin/example/internal/domain"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/example/internal/observability"
	"github.com/gustavogitzel/golphin/relay"
	relaypostgres "github.com/gustavogitzel/golphin/relay/postgres"
	relaysnapshot "github.com/gustavogitzel/golphin/relay/snapshot"
	"github.com/gustavogitzel/golphin/snapshotbus"
	"github.com/gustavogitzel/golphin/snapshotstore"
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

	stopDatadog := datadog.Start("snapshot-relay")
	defer stopDatadog()

	logger := observability.NewLogger("snapshot-relay")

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
		golphinapp.WithDatadog("snapshot-relay"),
	)
	if err != nil {
		log.Fatalf("bootstrap: %v", err)
	}
	defer comp.Close()

	// The single (postgres) snapshot store, for deserialization.
	store, err := comp.SnapshotStore.Get(snapshotstore.SnapshotStoreID("primary"))
	if err != nil {
		log.Fatalf("snapshot store: %v", err)
	}

	// Snapshot bus (publish → Kafka).
	snapshotHandlers, err := snapshotbus.NewSnapshotHandlerRegistry[orderdomain.OrderID, orderdomain.Order]()
	if err != nil {
		log.Fatalf("snapshot handler registry: %v", err)
	}
	snapshotBus, err := comp.NewSnapshotBus[orderdomain.OrderID, orderdomain.Order](ctx, snapshotHandlers)
	if err != nil {
		log.Fatalf("snapshot bus: %v", err)
	}

	handler := relaysnapshot.Handler[orderdomain.OrderID, orderdomain.Order](store, snapshotBus)

	outbox := relaypostgres.NewStore(comp.Postgres(), "snapshot_outbox")
	relayInstance, err := comp.NewRelay(relay.Config{
		Store:      outbox,
		Handler:    handler,
		NumWorkers: cfg.Golphin.SnapshotRelay.Workers,
		BatchSize:  cfg.Golphin.SnapshotRelay.BatchSize,
	})
	if err != nil {
		log.Fatalf("relay: %v", err)
	}

	logger.Info("snapshot relay started")
	if err := relayInstance.Start(ctx); err != nil {
		log.Fatalf("relay start: %v", err)
	}
	defer func() { _ = relayInstance.Stop(context.Background()) }()

	metricsSrv := &http.Server{Addr: envOr("METRICS_ADDR", ":8084"), Handler: comp.Mux}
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
