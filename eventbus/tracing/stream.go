package tracing

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

// TracingEventStreamDispatcherMiddleware starts an "event_stream.dispatch" span
// around event stream dispatcher execution.
func TracingEventStreamDispatcherMiddleware[ID golphin.AggregateID, E golphin.Event]() eventbus.EventStreamDispatcherMiddleware[ID, E] {
	return func(next eventbus.EventStreamDispatchFunc[ID, E]) eventbus.EventStreamDispatchFunc[ID, E] {
		return func(ctx context.Context, esv eventbus.DispatchedEventStreamVersion[ID, E]) error {
			ctx, span := tracing.StartSpan(ctx, "event_stream.dispatch", eventStreamAttributes(esv.EventStreamVersion)...)
			defer span.End()

			err := next(ctx, esv)
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
			}
			return err
		}
	}
}

// TracingEventStreamHandlerMiddleware starts an "event_stream.handle" span around
// event stream handler execution.
func TracingEventStreamHandlerMiddleware[ID golphin.AggregateID, E golphin.Event]() eventbus.EventStreamHandlerMiddleware[ID, E] {
	return func(next eventbus.EventStreamHandleFunc[ID, E]) eventbus.EventStreamHandleFunc[ID, E] {
		return func(ctx context.Context, esv eventbus.HandledEventStreamVersion[ID, E]) error {
			ctx, span := tracing.StartSpan(ctx, "event_stream.handle", eventStreamAttributes(esv.Dispatched.EventStreamVersion)...)
			defer span.End()

			err := next(ctx, esv)
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
			}
			return err
		}
	}
}

func eventStreamAttributes[ID golphin.AggregateID, E golphin.Event](esv golphin.EventStreamVersion[ID, E]) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("aggregate_id", esv.AggregateID.String()),
		attribute.String("version", esv.Version.String()),
		attribute.Int("events", len(esv.Events)),
	}
}
