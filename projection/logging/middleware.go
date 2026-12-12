// Package logging provides projection middlewares that log poll cycles through
// the framework's logging.Logger facade, mirroring relay/logging.
package logging

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/projection"
)

// LoggingProjectionMiddleware logs each non-empty batch at info level and
// failures at error level, recording the subscription name, applied count and
// duration. Empty polls are silent (the manager polls constantly).
func LoggingProjectionMiddleware(l logging.Logger) projection.MiddlewareFactory {
	return func(name projection.SubscriptionName) projection.Middleware {
		return func(next projection.ExecuteFunc) projection.ExecuteFunc {
			return func(ctx context.Context) (int, error) {
				start := time.Now()
				n, err := next(ctx)
				duration := time.Since(start)
				if err != nil {
					l.ErrorContext(ctx, "projection batch failed",
						"subscription", name,
						"applied", n,
						"duration", duration,
						"error", err,
					)
					return n, err
				}
				if n > 0 {
					l.InfoContext(ctx, "projection batch applied",
						"subscription", name,
						"applied", n,
						"duration", duration,
					)
				}
				return n, nil
			}
		}
	}
}
