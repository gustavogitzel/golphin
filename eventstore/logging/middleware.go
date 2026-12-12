// Package logging provides an event store decorator that logs append, load and
// find-latest-version operations through the framework's logging.Logger facade.
package logging

import (
	"context"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/logging"
)

// AggregateRegistry is the minimal registry the logging middleware consumes to
// resolve an aggregate id back to its aggregate name.
type AggregateRegistry interface {
	FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error)
}

// LoggingMiddleware returns an event store decorator that logs every operation
// at debug level, failures at error level, and records durations.
// Because the event store decorator is type-erased, the load variants
// (AfterVersion, UpToVersion, Range) all observe through the same load
// middleware and therefore cannot qualify the version/range in the message.
func LoggingMiddleware(l logging.Logger, registry AggregateRegistry) eventstore.EventStoreMiddleware {
	return eventstore.EventStoreMiddleware{
		AppendToStream:              logAppend(l, registry),
		LoadEventStream:             logLoad(l, registry),
		LoadEventStreamAfterVersion: logLoad(l, registry),
		LoadEventStreamUpToVersion:  logLoad(l, registry),
		LoadEventStreamRange:        logLoad(l, registry),
		FindLatestVersion:           logFindLatest(l, registry),
	}
}

// aggregateKey renders the "type:id" key from the aggregate id. It mirrors the
// the aggregate metadata key used by the logging decorator.
func aggregateKey(registry AggregateRegistry, id golphin.AggregateID) string {
	name := reflect.TypeOf(id).String()
	if m, err := registry.FindByAggregateID(id); err == nil {
		name = m.Name
	}
	return golphin.AggregateKey{AggregateType: name, AggregateID: id.String()}.String()
}

func logAppend(l logging.Logger, registry AggregateRegistry) eventstore.AppendMiddleware {
	return func(next eventstore.AppendFunc) eventstore.AppendFunc {
		return func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID, raw eventstore.RawEventStreamVersion) error {
			k := aggregateKey(registry, aggregateID)

			l.DebugContext(ctx, "appending event stream",
				"eventStoreId", id.String(),
				"aggregateKey", k,
				"version", raw.Version.String(),
				"events", raw.TotalEvents,
			)

			start := time.Now()
			err := next(ctx, id, aggregateID, raw)
			if err != nil {
				l.ErrorContext(ctx, "failed to append event stream",
					"eventStoreId", id.String(),
					"aggregateKey", k,
					"version", raw.Version.String(),
					"events", raw.TotalEvents,
					"error", err,
				)
				return err
			}

			l.DebugContext(ctx, "event stream appended",
				"eventStoreId", id.String(),
				"aggregateKey", k,
				"version", raw.Version.String(),
				"events", raw.TotalEvents,
				"duration", time.Since(start),
			)
			return nil
		}
	}
}

func logLoad(l logging.Logger, registry AggregateRegistry) eventstore.LoadMiddleware {
	return func(next eventstore.LoadFunc) eventstore.LoadFunc {
		return func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID) ([]eventstore.RawEventStreamVersion, error) {
			k := aggregateKey(registry, aggregateID)

			l.DebugContext(ctx, "loading event stream",
				"eventStoreId", id.String(),
				"aggregateKey", k,
			)

			start := time.Now()
			raws, err := next(ctx, id, aggregateID)
			if err != nil {
				l.ErrorContext(ctx, "failed to load event stream",
					"eventStoreId", id.String(),
					"aggregateKey", k,
					"error", err,
				)
				return raws, err
			}

			total := 0
			for _, raw := range raws {
				total += raw.TotalEvents
			}
			l.DebugContext(ctx, "event stream loaded",
				"eventStoreId", id.String(),
				"aggregateKey", k,
				"events", total,
				"duration", time.Since(start),
			)
			return raws, nil
		}
	}
}

func logFindLatest(l logging.Logger, registry AggregateRegistry) eventstore.FindLatestMiddleware {
	return func(next eventstore.FindLatestFunc) eventstore.FindLatestFunc {
		return func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID) (golphin.Version, error) {
			k := aggregateKey(registry, aggregateID)

			l.DebugContext(ctx, "finding latest event stream version",
				"eventStoreId", id.String(),
				"aggregateKey", k,
			)

			start := time.Now()
			version, err := next(ctx, id, aggregateID)
			if err != nil {
				l.ErrorContext(ctx, "failed to find latest event stream version",
					"eventStoreId", id.String(),
					"aggregateKey", k,
					"error", err,
				)
				return version, err
			}

			l.DebugContext(ctx, "latest event stream version found",
				"eventStoreId", id.String(),
				"aggregateKey", k,
				"version", version.String(),
				"duration", time.Since(start),
			)
			return version, nil
		}
	}
}
