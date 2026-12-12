package logging

import (
	"context"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/querybus"
)

// LoggingDispatcherMiddleware logs the dispatch of a query and its duration.
// It consumes the framework's logging.Logger facade.
func LoggingDispatcherMiddleware(l logging.Logger) querybus.DispatchMiddleware {
	return func(next querybus.DispatchFunc) querybus.DispatchFunc {
		return func(ctx context.Context, query querybus.DispatchedQuery) (any, error) {
			queryType := reflect.TypeOf(query.Query).String()

			l.DebugContext(ctx, "dispatching query",
				"query", queryType,
			)

			start := time.Now()
			result, err := next(ctx, query)
			duration := time.Since(start)

			if err != nil {
				l.ErrorContext(ctx, "query dispatch failed",
					"query", queryType,
					"duration", duration,
					"error", err,
				)
				return result, err
			}

			l.DebugContext(ctx, "query dispatched",
				"query", queryType,
				"duration", duration,
			)
			return result, nil
		}
	}
}
