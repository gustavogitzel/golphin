package logging

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/logging"
)

// LoggingEventStreamDispatcherMiddleware logs the dispatch of an event stream
// version and its duration.
func LoggingEventStreamDispatcherMiddleware[ID golphin.AggregateID, E golphin.Event](l logging.Logger) eventbus.EventStreamDispatcherMiddleware[ID, E] {
	return func(next eventbus.EventStreamDispatchFunc[ID, E]) eventbus.EventStreamDispatchFunc[ID, E] {
		return func(ctx context.Context, esv eventbus.DispatchedEventStreamVersion[ID, E]) error {
			key := esv.AggregateKey.String()
			version := esv.EventStreamVersion.Version

			l.DebugContext(ctx, "dispatching event stream",
				"aggregate", key,
				"version", version,
			)

			start := time.Now()
			err := next(ctx, esv)
			duration := time.Since(start)

			if err != nil {
				l.ErrorContext(ctx, "event stream dispatch failed",
					"aggregate", key,
					"version", version,
					"duration", duration,
					"error", err,
				)
				return err
			}

			l.DebugContext(ctx, "event stream dispatched",
				"aggregate", key,
				"version", version,
				"duration", duration,
			)
			return nil
		}
	}
}

// LoggingEventStreamHandlerMiddleware logs the handling of an event stream
// version and its duration.
func LoggingEventStreamHandlerMiddleware[ID golphin.AggregateID, E golphin.Event](l logging.Logger) eventbus.EventStreamHandlerMiddleware[ID, E] {
	return func(next eventbus.EventStreamHandleFunc[ID, E]) eventbus.EventStreamHandleFunc[ID, E] {
		return func(ctx context.Context, esv eventbus.HandledEventStreamVersion[ID, E]) error {
			key := esv.Dispatched.AggregateKey.String()
			version := esv.Dispatched.EventStreamVersion.Version

			l.DebugContext(ctx, "handling event stream",
				"aggregate", key,
				"version", version,
			)

			start := time.Now()
			err := next(ctx, esv)
			duration := time.Since(start)

			if err != nil {
				l.ErrorContext(ctx, "event stream handling failed",
					"aggregate", key,
					"version", version,
					"duration", duration,
					"error", err,
				)
				return err
			}

			l.DebugContext(ctx, "event stream handled",
				"aggregate", key,
				"version", version,
				"duration", duration,
			)
			return nil
		}
	}
}
