// Package tracing provides OpenTelemetry spans for event store operations,
// mirroring the logging and metrics packages.
package tracing

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

// TracingMiddleware returns an event store decorator that starts spans around
// append and load operations. Errors are recorded on the span.
func TracingMiddleware() eventstore.EventStoreMiddleware {
	return eventstore.EventStoreMiddleware{
		AppendToStream:              traceAppend,
		LoadEventStream:             traceLoad,
		LoadEventStreamAfterVersion: traceLoad,
		LoadEventStreamUpToVersion:  traceLoad,
		LoadEventStreamRange:        traceLoad,
	}
}

func traceAppend(next eventstore.AppendFunc) eventstore.AppendFunc {
	return func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID, raw eventstore.RawEventStreamVersion) error {
		ctx, span := tracing.StartSpan(ctx, "eventstore.append",
			attribute.String("event_store_id", id.String()),
			attribute.String("aggregate_id", aggregateID.String()),
			attribute.String("version", raw.Version.String()),
			attribute.Int("events", raw.TotalEvents),
		)
		defer span.End()

		err := next(ctx, id, aggregateID, raw)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		return err
	}
}

func traceLoad(next eventstore.LoadFunc) eventstore.LoadFunc {
	return func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID) ([]eventstore.RawEventStreamVersion, error) {
		ctx, span := tracing.StartSpan(ctx, "eventstore.load",
			attribute.String("event_store_id", id.String()),
			attribute.String("aggregate_id", aggregateID.String()),
		)
		defer span.End()

		raws, err := next(ctx, id, aggregateID)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		return raws, err
	}
}
