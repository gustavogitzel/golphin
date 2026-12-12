// Command worker consumes CreateOrder commands and OrderCreated events from
// Kafka. All infrastructure (Kafka wiring, stores, buses, consumers) is wired
// here from config; the domain registries and handlers are composed on top.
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
	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/datadog"
	"github.com/gustavogitzel/golphin/eventbus"
	orderavro "github.com/gustavogitzel/golphin/example/internal/adapters/avro/order"
	orderjson "github.com/gustavogitzel/golphin/example/internal/adapters/json/order"
	orderprotobuf "github.com/gustavogitzel/golphin/example/internal/adapters/protobuf/order"
	orderupstream "github.com/gustavogitzel/golphin/example/internal/adapters/services/upstream/order"
	ordercommand "github.com/gustavogitzel/golphin/example/internal/application/command/order"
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

	stopDatadog := datadog.Start("worker")
	defer stopDatadog()

	logger := observability.NewLogger("worker")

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
	jsonConverters, err := orderjson.NewJsonConverterRegistry()
	if err != nil {
		log.Fatalf("json converters: %v", err)
	}
	protobufConverters, err := orderprotobuf.NewProtobufConverterRegistry()
	if err != nil {
		log.Fatalf("protobuf converters: %v", err)
	}
	comp, err := golphinapp.Bootstrap(ctx, cfg,
		golphinapp.WithAggregateRegistry(aggregateRegistry),
		golphinapp.WithAvro(avroConverters),
		golphinapp.WithJackson(jsonConverters),
		golphinapp.WithProtobuf(protobufConverters),
		golphinapp.WithLogger(logger),
		golphinapp.WithPrometheus(),
		golphinapp.WithDatadog("worker"),
	)
	if err != nil {
		log.Fatalf("bootstrap: %v", err)
	}
	defer comp.Close()

	repo, err := orderdomain.NewRepository(comp.EventStore, nil)
	if err != nil {
		log.Fatalf("repository: %v", err)
	}

	// Event handlers (log order_created). With the relay, the worker is the
	// event writer only — snapshots are taken by the snapshot deployment.
	eventHandlers, err := eventbus.NewEventHandlerRegistry(
		eventbus.WithHandler[orderdomain.OrderCreated](orderupstream.LogEventHandler{Log: logger}),
	)
	if err != nil {
		log.Fatalf("event handler registry: %v", err)
	}
	eventBus, err := comp.NewEventBus(ctx, eventHandlers)
	if err != nil {
		log.Fatalf("event bus: %v", err)
	}
	eventStreamHandlers, err := eventbus.NewEventStreamHandlerRegistry[orderdomain.OrderID, orderdomain.OrderEvent]()
	if err != nil {
		log.Fatalf("event stream handler registry: %v", err)
	}
	eventStreamBus, err := comp.NewEventStreamBus[orderdomain.OrderID, orderdomain.OrderEvent](ctx, eventStreamHandlers)
	if err != nil {
		log.Fatalf("event stream bus: %v", err)
	}

	// Event stream collector: persist + publish stream + publish events.
	collect := comp.NewCollector[orderdomain.OrderID, orderdomain.OrderEvent](eventStreamBus, eventBus)

	// Command handlers (create_order → Kafka consumer; pay_order → SQS JSON
	// consumer; cancel_order → SQS Protobuf consumer). The mutex middleware is
	// injected automatically when the mutex is configured.
	createOrderHandler := ordercommand.NewCreateOrderHandler(repo, collect)
	payOrderHandler := ordercommand.NewPayOrderHandler(repo, collect, comp.Mutex)
	cancelOrderHandler := ordercommand.NewCancelOrderHandler(repo, collect, comp.Mutex)
	commandHandlers, err := comp.NewCommandHandlerRegistry(
		commandbus.WithHandler[ordercommand.CreateOrderCommand](createOrderHandler),
		commandbus.WithHandler[ordercommand.PayOrderCommand](payOrderHandler),
		commandbus.WithHandler[ordercommand.CancelOrderCommand](cancelOrderHandler),
	)
	if err != nil {
		log.Fatalf("command handler registry: %v", err)
	}

	// Consumer: commands and events are deserialized from the Avro converter
	// registry by schema type and routed to their handler registries.
	consumer, err := comp.NewConsumer(
		comp.ConsumeCommands(commandHandlers),
		comp.ConsumeEvents(eventHandlers),
	)
	if err != nil {
		log.Fatalf("consumer: %v", err)
	}

	logger.Info("worker started")
	if err := consumer.Start(ctx); err != nil {
		log.Fatalf("consumer start: %v", err)
	}
	defer func() { _ = consumer.Stop(context.Background()) }()

	// Metrics endpoint (Prometheus) — the mux only carries /metrics here.
	metricsSrv := &http.Server{Addr: envOr("METRICS_ADDR", ":8081"), Handler: comp.Mux}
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
