package tracing

import (
	"context"

	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel/codes"
)

// TracingHandlerMiddleware starts an "event.handle" span around handler
// execution. Errors are recorded on the span.
func TracingHandlerMiddleware() eventbus.HandlerMiddleware {
	return func(next eventbus.HandleFunc) eventbus.HandleFunc {
		return func(ctx context.Context, event eventbus.HandledEvent) error {
			ctx, span := tracing.StartSpan(ctx, "event.handle", eventAttributes(event.Dispatched)...)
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
