package logging

import (
	"context"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/logging"
)

// LoggingDispatcherMiddleware logs the dispatch of a command and its duration.
// It consumes the framework's logging.Logger facade.
func LoggingDispatcherMiddleware(l logging.Logger) commandbus.DispatchMiddleware {
	return func(next commandbus.DispatchFunc) commandbus.DispatchFunc {
		return func(ctx context.Context, command commandbus.DispatchedCommand) (any, error) {
			cmdType := reflect.TypeOf(command.Command).String()
			cmdID := command.Command.CommandID()
			key := aggregateKey(command)

			l.DebugContext(ctx, "dispatching command",
				"command", cmdType,
				"commandId", cmdID,
				"aggregate", key,
			)

			start := time.Now()
			result, err := next(ctx, command)
			duration := time.Since(start)

			if err != nil {
				l.ErrorContext(ctx, "command dispatch failed",
					"command", cmdType,
					"commandId", cmdID,
					"aggregate", key,
					"duration", duration,
					"error", err,
				)
				return result, err
			}

			l.DebugContext(ctx, "command dispatched",
				"command", cmdType,
				"commandId", cmdID,
				"aggregate", key,
				"duration", duration,
			)
			return result, nil
		}
	}
}
