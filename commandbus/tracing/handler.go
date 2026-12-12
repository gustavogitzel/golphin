package tracing

import (
	"context"

	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel/codes"
)

// TracingHandlerMiddleware starts a "command.handle" span around handler
// execution. Errors are recorded on the span (status Error + recorded error).
func TracingHandlerMiddleware() commandbus.HandlerMiddleware {
	return func(next commandbus.HandleFunc) commandbus.HandleFunc {
		return func(ctx context.Context, command commandbus.HandledCommand) (any, error) {
			ctx, span := tracing.StartSpan(ctx, "command.handle", commandAttributes(ctx, command.Dispatched)...)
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
