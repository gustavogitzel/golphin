package logging

import (
	"context"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/querybus"
)

// LoggingHandlerMiddleware logs the handling of a query and its duration.
// It consumes the framework's logging.Logger facade.
func LoggingHandlerMiddleware(l logging.Logger) querybus.HandlerMiddleware {
	return func(next querybus.HandleFunc) querybus.HandleFunc {
		return func(ctx context.Context, query querybus.HandledQuery) (any, error) {
			queryType := reflect.TypeOf(query.Dispatched.Query).String()

			l.DebugContext(ctx, "handling query",
				"query", queryType,
			)

			start := time.Now()
			result, err := next(ctx, query)
			duration := time.Since(start)

			if err != nil {
				l.ErrorContext(ctx, "query handling failed",
					"query", queryType,
					"duration", duration,
					"error", err,
				)
				return result, err
			}

			l.DebugContext(ctx, "query handled",
				"query", queryType,
				"duration", duration,
			)
			return result, nil
		}
	}
}
