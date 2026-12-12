// Package autoconfigure builds a query bus with logging and metrics middlewares
// injected automatically (mandatory observability), mirroring the command/event/
// snapshot bus autoconfigurations. The application supplies the query handler
// registry (the generic querybus, not the in-memory concrete dispatcher).
package autoconfigure

import (
	"context"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/querybus"
	qblogging "github.com/gustavogitzel/golphin/querybus/logging"
	querymemory "github.com/gustavogitzel/golphin/querybus/memory"
	qbmetrics "github.com/gustavogitzel/golphin/querybus/metrics"
)

// NewQueryBus builds an in-memory query bus, injecting logging and metrics
// dispatcher and handler middlewares unconditionally. Pass the query handler
// registry (built with querybus.WithHandler); do not add middlewares manually.
// The `cfg` routes query types to the in-memory dispatcher: each dispatcher
// entry's query types are registered explicitly. When no query type is
// registered across all entries, the in-memory dispatcher is registered as the
// default dispatcher (preserving the previous behavior).
func NewQueryBus(
	handlers querybus.QueryHandlerRegistry,
	cfg config.QueryBusConfig,
	logger logging.Logger,
	meter metrics.Meter,
) (querybus.QueryBus, error) {
	memDispatcher := querymemory.NewInMemoryQueryDispatcher(decorateQueryHandlers(handlers, logger, meter))

	opts := []querybus.DispatcherOption{
		querybus.WithDispatcherMiddleware(
			qblogging.LoggingDispatcherMiddleware(logger),
			qbmetrics.TimingDispatcherMiddleware(meter),
			qbmetrics.CountingDispatcherMiddleware(meter),
		),
	}

	registered := 0
	for _, d := range cfg.InMemory.Dispatchers {
		for _, qt := range d.QueryTypes {
			opts = append(opts, querybus.WithDispatcherForQuery(qt, memDispatcher))
			registered++
		}
	}
	if registered == 0 {
		opts = append(opts, querybus.WithDefaultDispatcher(memDispatcher))
	}

	registry, err := querybus.NewQueryDispatcherRegistry(opts...)
	if err != nil {
		return nil, err
	}

	return querybus.NewQueryBus(registry), nil
}

// decorateQueryHandlers wraps the query handler registry with logging and
// metrics handler middlewares (mandatory observability).
func decorateQueryHandlers(handlers querybus.QueryHandlerRegistry, logger logging.Logger, meter metrics.Meter) querybus.QueryHandlerRegistry {
	return &middlewareHandlerRegistry{
		delegate: handlers,
		middlewares: []querybus.HandlerMiddleware{
			qblogging.LoggingHandlerMiddleware(logger),
			qbmetrics.TimingHandlerMiddleware(meter),
			qbmetrics.CountingHandlerMiddleware(meter),
		},
	}
}

type middlewareHandlerRegistry struct {
	delegate    querybus.QueryHandlerRegistry
	middlewares []querybus.HandlerMiddleware
}

func (r *middlewareHandlerRegistry) Handle(ctx context.Context, query querybus.HandledQuery) (any, error) {
	exec := querybus.HandleFunc(func(ctx context.Context, query querybus.HandledQuery) (any, error) {
		return r.delegate.Handle(ctx, query)
	})
	for i := len(r.middlewares) - 1; i >= 0; i-- {
		exec = r.middlewares[i](exec)
	}
	return exec(ctx, query)
}
