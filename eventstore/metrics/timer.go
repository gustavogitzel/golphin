package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	appendTotalTimer = "golphin.eventstore.eventstream.append.total.timer"
	loadTotalTimer   = "golphin.eventstore.eventstream.load.total.timer"
	versionFindTimer = "golphin.eventstore.eventstream.version.find.total.timer"
)

// TimingMiddleware returns an event store decorator that records the duration
// of append, load and find-latest-version operations.
func TimingMiddleware(meter metrics.Meter, registry AggregateRegistry) eventstore.EventStoreMiddleware {
	return eventstore.EventStoreMiddleware{
		AppendToStream:              timeAppend(meter, registry),
		LoadEventStream:             timeLoad(meter, registry),
		LoadEventStreamAfterVersion: timeLoad(meter, registry),
		LoadEventStreamUpToVersion:  timeLoad(meter, registry),
		LoadEventStreamRange:        timeLoad(meter, registry),
		FindLatestVersion:           timeFindLatest(meter, registry),
	}
}

func timeAppend(meter metrics.Meter, registry AggregateRegistry) eventstore.AppendMiddleware {
	return func(next eventstore.AppendFunc) eventstore.AppendFunc {
		return func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID, raw eventstore.RawEventStreamVersion) error {
			labels := eventStreamLabels(id, aggregateID, registry)
			start := time.Now()
			defer func() {
				meter.Timer(appendTotalTimer, "Total event stream append timer", labels).Record(time.Since(start))
			}()
			return next(ctx, id, aggregateID, raw)
		}
	}
}

func timeLoad(meter metrics.Meter, registry AggregateRegistry) eventstore.LoadMiddleware {
	return func(next eventstore.LoadFunc) eventstore.LoadFunc {
		return func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID) ([]eventstore.RawEventStreamVersion, error) {
			labels := eventStreamLabels(id, aggregateID, registry)
			start := time.Now()
			defer func() {
				meter.Timer(loadTotalTimer, "Total event stream load timer", labels).Record(time.Since(start))
			}()
			return next(ctx, id, aggregateID)
		}
	}
}

func timeFindLatest(meter metrics.Meter, registry AggregateRegistry) eventstore.FindLatestMiddleware {
	return func(next eventstore.FindLatestFunc) eventstore.FindLatestFunc {
		return func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID) (golphin.Version, error) {
			labels := eventStreamLabels(id, aggregateID, registry)
			start := time.Now()
			defer func() {
				meter.Timer(versionFindTimer, "Total found version timer", labels).Record(time.Since(start))
			}()
			return next(ctx, id, aggregateID)
		}
	}
}
