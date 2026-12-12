package logging

import (
	"context"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/logging"
)

// LoggingHandlerMiddleware logs the handling of an event and its duration.
func LoggingHandlerMiddleware(l logging.Logger) eventbus.HandlerMiddleware {
	return func(next eventbus.HandleFunc) eventbus.HandleFunc {
		return func(ctx context.Context, event eventbus.HandledEvent) error {
			evType := reflect.TypeOf(event.Dispatched.Event).String()
			evID := event.Dispatched.Event.EventID()
			key := event.Dispatched.AggregateKey.String()

			l.DebugContext(ctx, "handling event",
				"event", evType,
				"eventId", evID,
				"aggregate", key,
			)

			start := time.Now()
			err := next(ctx, event)
			duration := time.Since(start)

			if err != nil {
				l.ErrorContext(ctx, "event handling failed",
					"event", evType,
					"eventId", evID,
					"aggregate", key,
					"duration", duration,
					"error", err,
				)
				return err
			}

			l.DebugContext(ctx, "event handled",
				"event", evType,
				"eventId", evID,
				"aggregate", key,
				"duration", duration,
			)
			return nil
		}
	}
}
