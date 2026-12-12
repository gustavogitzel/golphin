// Package logging provides a relay worker middleware that logs batch execution
// through the framework's logging.Logger facade.
package logging

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/relay"
)

// LoggingWorkerMiddleware logs each non-empty batch at info level and failures
// at error level, recording the entries count and duration. Empty polls are
// silent (the worker polls constantly, so logging them would spam).
func LoggingWorkerMiddleware(l logging.Logger) relay.WorkerMiddleware {
	return func(next relay.WorkerExecuteFunc) relay.WorkerExecuteFunc {
		return func(ctx context.Context) (int, error) {
			start := time.Now()
			n, err := next(ctx)
			duration := time.Since(start)
			if err != nil {
				l.ErrorContext(ctx, "relay batch failed",
					"entries", n,
					"duration", duration,
					"error", err,
				)
				return n, err
			}
			if n > 0 {
				l.InfoContext(ctx, "relay batch completed",
					"entries", n,
					"duration", duration,
				)
			}
			return n, nil
		}
	}
}
