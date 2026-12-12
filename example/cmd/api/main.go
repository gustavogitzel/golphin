// Command api is the HTTP write/read entry point of the example. All
// infrastructure (Kafka wiring, stores, buses, store endpoints, query bus) is
// wired here from config; the domain registries and handlers are composed on top
// (constructor injection).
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
	orderhttp "github.com/gustavogitzel/golphin/example/internal/adapters/http"
	orderjson "github.com/gustavogitzel/golphin/example/internal/adapters/json/order"
	orderprotobuf "github.com/gustavogitzel/golphin/example/internal/adapters/protobuf/order"
	orderquery "github.com/gustavogitzel/golphin/example/internal/application/query/order"
	"github.com/gustavogitzel/golphin/example/internal/domain"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/example/internal/observability"
	orderprojection "github.com/gustavogitzel/golphin/example/internal/projection"
	"github.com/gustavogitzel/golphin/querybus"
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

	stopDatadog := datadog.Start("api")
	defer stopDatadog()

	logger := observability.NewLogger("api")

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
		golphinapp.WithDatadog("api"),
	)
	if err != nil {
		log.Fatalf("bootstrap: %v", err)
	}
	defer comp.Close()

	repo, err := orderdomain.NewRepository(comp.EventStore, nil)
	if err != nil {
		log.Fatalf("repository: %v", err)
	}

	// Command bus: create_order → Kafka (Avro), pay_order → SQS (JSON). The api
	// only publishes commands (no in-memory command handlers).
	commandHandlers, err := comp.NewCommandHandlerRegistry()
	if err != nil {
		log.Fatalf("command handler registry: %v", err)
	}
	commandBus, err := comp.NewCommandBus(ctx, commandHandlers)
	if err != nil {
		log.Fatalf("command bus: %v", err)
	}

	// Query bus (in-memory). Logging/metrics are injected by the constructor.
	// FindOrdersByCustomer reads the order_summary projection (maintained by the
	// projection deployment) — search by field, which the event store can't give.
	summaryStore := orderprojection.NewSummaryStore(comp.Postgres())
	queryHandlers, err := querybus.NewQueryHandlerRegistry(
		querybus.WithHandler[orderquery.FindOrderByIdQuery](orderquery.NewFindOrderByIdQueryHandler(repo)),
		querybus.WithHandler[orderquery.FindOrdersByCustomerQuery](orderquery.NewFindOrdersByCustomerQueryHandler(summaryStore)),
	)
	if err != nil {
		log.Fatalf("query handler registry: %v", err)
	}
	queryBus, err := comp.NewQueryBus(queryHandlers)
	if err != nil {
		log.Fatalf("query bus: %v", err)
	}

	// Store read endpoints + domain HTTP handlers.
	if err := comp.RegisterStoreEndpoints[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order](); err != nil {
		log.Fatalf("store endpoints: %v", err)
	}
	orderhttp.NewOrderHandler(commandBus, queryBus, logger).Register(comp.Mux)

	srv := &http.Server{Addr: envOr("HTTP_ADDR", ":8080"), Handler: comp.Mux}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()

	logger.Info("api listening", "addr", srv.Addr)
	select {
	case err := <-errCh:
		log.Fatalf("http: %v", err)
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}
}
