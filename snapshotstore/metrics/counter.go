package metrics

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

const (
	saveTotalCounter             = "golphin.snapshotstore.snapshot.save.total.counter"
	saveSuccessfulCounter        = "golphin.snapshotstore.snapshot.save.successful.counter"
	saveFailedCounter            = "golphin.snapshotstore.snapshot.save.failed.counter"
	findTotalCounter             = "golphin.snapshotstore.snapshot.find.total.counter"
	findSuccessfulCounter        = "golphin.snapshotstore.snapshot.find.successful.counter"
	findFailedCounter            = "golphin.snapshotstore.snapshot.find.failed.counter"
	versionFindTotalCounter      = "golphin.snapshotstore.snapshot.version.find.total.counter"
	versionFindSuccessfulCounter = "golphin.snapshotstore.snapshot.version.find.successful.counter"
	versionFindFailedCounter     = "golphin.snapshotstore.snapshot.version.find.failed.counter"
	removeTotalCounter           = "golphin.snapshotstore.snapshot.remove.total.counter"
	removeSuccessfulCounter      = "golphin.snapshotstore.snapshot.remove.successful.counter"
	removeFailedCounter          = "golphin.snapshotstore.snapshot.remove.failed.counter"
)

// CountingMiddleware returns a snapshot store decorator that counts save, find,
// remove and find-latest-version operations (total, successful, failed).
func CountingMiddleware(meter metrics.Meter, registry AggregateRegistry) snapshotstore.SnapshotStoreMiddleware {
	return snapshotstore.SnapshotStoreMiddleware{
		SaveSnapshot:      countSave(meter, registry),
		FindSnapshot:      countFind(meter, registry),
		RemoveSnapshot:    countRemove(meter, registry),
		FindLatestVersion: countFindLatest(meter, registry),
	}
}

func countSave(meter metrics.Meter, registry AggregateRegistry) snapshotstore.SaveMiddleware {
	return func(next snapshotstore.SaveFunc) snapshotstore.SaveFunc {
		return func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID, raw snapshotstore.RawAggregateSnapshot) error {
			labels := streamLabels(id, aggregateID, registry)

			err := next(ctx, id, aggregateID, raw)

			meter.Counter(saveTotalCounter, "Total snapshot save counter", labels).Inc()
			if err != nil {
				meter.Counter(saveFailedCounter, "Failed snapshot save counter", streamErrorLabels(id, aggregateID, registry, err)).Inc()
			} else {
				meter.Counter(saveSuccessfulCounter, "Successful snapshot save counter", labels).Inc()
			}
			return err
		}
	}
}

func countFind(meter metrics.Meter, registry AggregateRegistry) snapshotstore.FindMiddleware {
	return func(next snapshotstore.FindFunc) snapshotstore.FindFunc {
		return func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID) (*snapshotstore.RawAggregateSnapshot, error) {
			labels := streamLabels(id, aggregateID, registry)

			raw, err := next(ctx, id, aggregateID)

			meter.Counter(findTotalCounter, "Total snapshot find counter", labels).Inc()
			if err != nil {
				meter.Counter(findFailedCounter, "Failed snapshot find counter", streamErrorLabels(id, aggregateID, registry, err)).Inc()
				return raw, err
			}
			meter.Counter(findSuccessfulCounter, "Successful snapshot find counter", labels).Inc()
			return raw, nil
		}
	}
}

func countRemove(meter metrics.Meter, registry AggregateRegistry) snapshotstore.RemoveMiddleware {
	return func(next snapshotstore.RemoveFunc) snapshotstore.RemoveFunc {
		return func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID, version *golphin.Version) error {
			labels := streamLabels(id, aggregateID, registry)

			err := next(ctx, id, aggregateID, version)

			meter.Counter(removeTotalCounter, "Total snapshot remove counter", labels).Inc()
			if err != nil {
				meter.Counter(removeFailedCounter, "Failed snapshot remove counter", streamErrorLabels(id, aggregateID, registry, err)).Inc()
			} else {
				meter.Counter(removeSuccessfulCounter, "Successful snapshot remove counter", labels).Inc()
			}
			return err
		}
	}
}

func countFindLatest(meter metrics.Meter, registry AggregateRegistry) snapshotstore.FindLatestMiddleware {
	return func(next snapshotstore.FindLatestFunc) snapshotstore.FindLatestFunc {
		return func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID) (golphin.Version, error) {
			labels := streamLabels(id, aggregateID, registry)

			version, err := next(ctx, id, aggregateID)

			meter.Counter(versionFindTotalCounter, "Total found version counter", labels).Inc()
			if err != nil {
				meter.Counter(versionFindFailedCounter, "Failed found version counter", streamErrorLabels(id, aggregateID, registry, err)).Inc()
				return version, err
			}
			meter.Counter(versionFindSuccessfulCounter, "Successful found version counter", labels).Inc()
			return version, nil
		}
	}
}
