package tracing

import (
	"context"

	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel/codes"
)

// TracingDispatcherMiddleware starts a "command.dispatch" span around dispatcher
// execution. Errors are recorded on the span (status Error + recorded error).
func TracingDispatcherMiddleware() commandbus.DispatchMiddleware {
	return func(next commandbus.DispatchFunc) commandbus.DispatchFunc {
		return func(ctx context.Context, command commandbus.DispatchedCommand) (any, error) {
			ctx, span := tracing.StartSpan(ctx, "command.dispatch", commandAttributes(ctx, command)...)
			defer span.End()

			result, err := next(ctx, command)
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
			}
			return result, err
		}
	}
}
