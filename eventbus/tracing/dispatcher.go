package tracing

import (
	"context"

	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel/codes"
)

// TracingDispatcherMiddleware starts an "event.dispatch" span around dispatcher
// execution. Errors are recorded on the span.
func TracingDispatcherMiddleware() eventbus.DispatchMiddleware {
	return func(next eventbus.DispatchFunc) eventbus.DispatchFunc {
		return func(ctx context.Context, event eventbus.DispatchedEvent) error {
			ctx, span := tracing.StartSpan(ctx, "event.dispatch", eventAttributes(event)...)
			defer span.End()

			err := next(ctx, event)
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
			}
			return err
		}
	}
}
