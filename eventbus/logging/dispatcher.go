// Package logging provides event bus middleware that logs event dispatch and
// handling through the framework's logging.Logger facade.
package logging

import (
	"context"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/logging"
)

// LoggingDispatcherMiddleware logs the dispatch of an event and its duration.
func LoggingDispatcherMiddleware(l logging.Logger) eventbus.DispatchMiddleware {
	return func(next eventbus.DispatchFunc) eventbus.DispatchFunc {
		return func(ctx context.Context, event eventbus.DispatchedEvent) error {
			evType := reflect.TypeOf(event.Event).String()
			evID := event.Event.EventID()
			key := event.AggregateKey.String()

			l.DebugContext(ctx, "dispatching event",
				"event", evType,
				"eventId", evID,
				"aggregate", key,
			)

			start := time.Now()
			err := next(ctx, event)
			duration := time.Since(start)

			if err != nil {
				l.ErrorContext(ctx, "event dispatch failed",
					"event", evType,
					"eventId", evID,
					"aggregate", key,
					"duration", duration,
					"error", err,
				)
				return err
			}

			l.DebugContext(ctx, "event dispatched",
				"event", evType,
				"eventId", evID,
				"aggregate", key,
				"duration", duration,
			)
			return nil
		}
	}
}
