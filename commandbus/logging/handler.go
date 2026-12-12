package logging

import (
	"context"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/logging"
)

// LoggingHandlerMiddleware logs the handling of a command and its duration.
// It consumes the framework's logging.Logger facade.
func LoggingHandlerMiddleware(l logging.Logger) commandbus.HandlerMiddleware {
	return func(next commandbus.HandleFunc) commandbus.HandleFunc {
		return func(ctx context.Context, command commandbus.HandledCommand) (any, error) {
			cmdType := reflect.TypeOf(command.Dispatched.Command).String()
			cmdID := command.Dispatched.Command.CommandID()
			key := aggregateKey(command.Dispatched)

			l.DebugContext(ctx, "handling command",
				"command", cmdType,
				"commandId", cmdID,
				"aggregate", key,
			)

			start := time.Now()
			result, err := next(ctx, command)
			duration := time.Since(start)

			if err != nil {
				l.ErrorContext(ctx, "command handling failed",
					"command", cmdType,
					"commandId", cmdID,
					"aggregate", key,
					"duration", duration,
					"error", err,
				)
				return result, err
			}

			l.DebugContext(ctx, "command handled",
				"command", cmdType,
				"commandId", cmdID,
				"aggregate", key,
				"duration", duration,
			)
			return result, nil
		}
	}
}
