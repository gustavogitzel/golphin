// Package tracing provides OpenTelemetry spans for projection poll cycles,
// mirroring relay/tracing.
package tracing

import (
	"context"

	"github.com/gustavogitzel/golphin/projection"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

// TracingProjectionMiddleware starts a "projection.batch" span around each poll
// cycle, tagging the subscription and recording the applied count and any error.
func TracingProjectionMiddleware() projection.MiddlewareFactory {
	return func(name projection.SubscriptionName) projection.Middleware {
		return func(next projection.ExecuteFunc) projection.ExecuteFunc {
			return func(ctx context.Context) (int, error) {
				ctx, span := tracing.StartSpan(ctx, "projection.batch", attribute.String("subscription", string(name)))
				defer span.End()

				n, err := next(ctx)
				span.SetAttributes(attribute.Int("applied", n))
				if err != nil {
					span.RecordError(err)
					span.SetStatus(codes.Error, err.Error())
				}
				return n, err
			}
		}
	}
}
