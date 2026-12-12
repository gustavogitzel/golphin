// Command snapshot is the snapshot writer deployment: it consumes event stream
// versions from Kafka and snapshots the aggregate when the threshold is reached,
// saving the snapshot to the snapshot store (and, via the relay outbox
// middleware, to snapshot_outbox). The snapshot-relay deployment publishes those
// snapshots — so this deployment never publishes directly (no double-write).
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
	eventsnapshotter "github.com/gustavogitzel/golphin/eventbus/snapshotter"
	orderavro "github.com/gustavogitzel/golphin/example/internal/adapters/avro/order"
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

	stopDatadog := datadog.Start("snapshot")
	defer stopDatadog()

	logger := observability.NewLogger("snapshot")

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
		golphinapp.WithDatadog("snapshot"),
	)
	if err != nil {
		log.Fatalf("bootstrap: %v", err)
	}
	defer comp.Close()

	repo, err := orderdomain.NewRepository(comp.EventStore, nil)
	if err != nil {
		log.Fatalf("repository: %v", err)
	}

	// Snapshotter: threshold-based snapshots (config `snapshotter.thresholds`),
	// triggered by each consumed event stream version. It saves the snapshot (the
	// outbox middleware also writes it to snapshot_outbox for the relay).
	comp.RegisterAggregateRepository[orderdomain.OrderID, orderdomain.Order]("order", orderdomain.NewAggregateRepository(repo))
	snap, err := comp.NewSnapshotter()
	if err != nil {
		log.Fatalf("snapshotter: %v", err)
	}

	streamHandlers, err := eventbus.NewEventStreamHandlerRegistry[orderdomain.OrderID, orderdomain.OrderEvent](
		eventbus.WithDefaultStreamHandler(eventsnapshotter.NewSnapshotterEventStreamHandler[orderdomain.OrderID, orderdomain.OrderEvent](snap)),
	)
	if err != nil {
		log.Fatalf("event stream handler registry: %v", err)
	}

	// Event stream consumer (Kafka). The stream is deserialized from the Avro
	// converter registry by the slice type.
	consumer, err := comp.NewConsumer(
		comp.ConsumeEventStreams[orderdomain.OrderID, orderdomain.OrderEvent](streamHandlers),
	)
	if err != nil {
		log.Fatalf("consumer: %v", err)
	}

	logger.Info("snapshot writer started")
	if err := consumer.Start(ctx); err != nil {
		log.Fatalf("consumer start: %v", err)
	}
	defer func() { _ = consumer.Stop(context.Background()) }()

	metricsSrv := &http.Server{Addr: envOr("METRICS_ADDR", ":8082"), Handler: comp.Mux}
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
