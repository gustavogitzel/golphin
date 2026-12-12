package metrics

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	appendTotalCounter           = "golphin.eventstore.eventstream.append.total.counter"
	appendSuccessfulCounter      = "golphin.eventstore.eventstream.append.successful.counter"
	appendFailedCounter          = "golphin.eventstore.eventstream.append.failed.counter"
	loadTotalCounter             = "golphin.eventstore.eventstream.load.total.counter"
	loadSuccessfulCounter        = "golphin.eventstore.eventstream.load.successful.counter"
	loadFailedCounter            = "golphin.eventstore.eventstream.load.failed.counter"
	versionFindTotalCounter      = "golphin.eventstore.eventstream.version.find.total.counter"
	versionFindSuccessfulCounter = "golphin.eventstore.eventstream.version.find.successful.counter"
	versionFindFailedCounter     = "golphin.eventstore.eventstream.version.find.failed.counter"
	versionLoadSuccessfulCounter = "golphin.eventstore.eventstreamversion.load.successful.counter"
)

// CountingMiddleware returns an event store decorator that counts append, load
// and find-latest-version operations (total, successful, failed).
// The per-event counters (event.append.*, event.load.*) are not
// ported: the type-erased decorator cannot observe individual event types.
func CountingMiddleware(meter metrics.Meter, registry AggregateRegistry) eventstore.EventStoreMiddleware {
	return eventstore.EventStoreMiddleware{
		AppendToStream:              countAppend(meter, registry),
		LoadEventStream:             countLoad(meter, registry),
		LoadEventStreamAfterVersion: countLoad(meter, registry),
		LoadEventStreamUpToVersion:  countLoad(meter, registry),
		LoadEventStreamRange:        countLoad(meter, registry),
		FindLatestVersion:           countFindLatest(meter, registry),
	}
}

func countAppend(meter metrics.Meter, registry AggregateRegistry) eventstore.AppendMiddleware {
	return func(next eventstore.AppendFunc) eventstore.AppendFunc {
		return func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID, raw eventstore.RawEventStreamVersion) error {
			labels := eventStreamLabels(id, aggregateID, registry)

			err := next(ctx, id, aggregateID, raw)

			meter.Counter(appendTotalCounter, "Total event stream append counter", labels).Inc()
			if err != nil {
				meter.Counter(appendFailedCounter, "Failed event stream append counter", eventStreamErrorLabels(id, aggregateID, registry, err)).Inc()
			} else {
				meter.Counter(appendSuccessfulCounter, "Successful event stream append counter", labels).Inc()
			}
			return err
		}
	}
}

func countLoad(meter metrics.Meter, registry AggregateRegistry) eventstore.LoadMiddleware {
	return func(next eventstore.LoadFunc) eventstore.LoadFunc {
		return func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID) ([]eventstore.RawEventStreamVersion, error) {
			labels := eventStreamLabels(id, aggregateID, registry)

			raws, err := next(ctx, id, aggregateID)

			meter.Counter(loadTotalCounter, "Total event stream load counter", labels).Inc()
			if err != nil {
				meter.Counter(loadFailedCounter, "Failed event stream load counter", eventStreamErrorLabels(id, aggregateID, registry, err)).Inc()
				return raws, err
			}

			meter.Counter(loadSuccessfulCounter, "Successful event stream load counter", labels).Inc()
			meter.Counter(versionLoadSuccessfulCounter, "Successful event stream version load counter", labels).Add(float64(len(raws)))
			return raws, nil
		}
	}
}

func countFindLatest(meter metrics.Meter, registry AggregateRegistry) eventstore.FindLatestMiddleware {
	return func(next eventstore.FindLatestFunc) eventstore.FindLatestFunc {
		return func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID) (golphin.Version, error) {
			labels := eventStreamLabels(id, aggregateID, registry)

			version, err := next(ctx, id, aggregateID)

			meter.Counter(versionFindTotalCounter, "Total found version counter", labels).Inc()
			if err != nil {
				meter.Counter(versionFindFailedCounter, "Failed found version counter", eventStreamErrorLabels(id, aggregateID, registry, err)).Inc()
				return version, err
			}

			meter.Counter(versionFindSuccessfulCounter, "Successful found version counter", labels).Inc()
			return version, nil
		}
	}
}
