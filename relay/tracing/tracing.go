// Package tracing provides OpenTelemetry spans for relay batch execution,
// mirroring the logging and metrics packages.
package tracing

import (
	"context"

	"github.com/gustavogitzel/golphin/relay"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

// TracingWorkerMiddleware starts a "relay.batch" span around each batch,
// recording the entries count and any error.
func TracingWorkerMiddleware() relay.WorkerMiddleware {
	return func(next relay.WorkerExecuteFunc) relay.WorkerExecuteFunc {
		return func(ctx context.Context) (int, error) {
			ctx, span := tracing.StartSpan(ctx, "relay.batch")
			defer span.End()

			n, err := next(ctx)
			span.SetAttributes(attribute.Int("entries", n))
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
			}
			return n, err
		}
	}
}
