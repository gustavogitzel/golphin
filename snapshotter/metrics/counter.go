package metrics

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/snapshotter"
)

const (
	checkedTotalCounter      = "golphin.snapshotter.snapshot.checked.total.counter"
	checkedSuccessfulCounter = "golphin.snapshotter.snapshot.checked.successful.counter"
	checkedFailedCounter     = "golphin.snapshotter.snapshot.checked.failed.counter"
	takenTotalCounter        = "golphin.snapshotter.snapshot.taken.total.counter"
	takenSuccessfulCounter   = "golphin.snapshotter.snapshot.taken.successful.counter"
	takenFailedCounter       = "golphin.snapshotter.snapshot.taken.failed.counter"
)

// CountingMiddleware returns a snapshotter decorator that counts the check and
// take operations (total, successful, failed).
func CountingMiddleware(meter metrics.Meter, registry AggregateRegistry) snapshotter.SnapshotterMiddleware {
	return snapshotter.SnapshotterMiddleware{
		CheckSnapshot: countCheck(meter, registry),
		TakeSnapshot:  countTake(meter, registry),
	}
}

func countCheck(meter metrics.Meter, registry AggregateRegistry) snapshotter.CheckSnapshotMiddleware {
	return func(next snapshotter.CheckSnapshotFunc) snapshotter.CheckSnapshotFunc {
		return func(ctx context.Context, aggregateID golphin.AggregateID) (golphin.VersionRange, error) {
			labels := snapshotterLabels(aggregateID, registry)

			versionRange, err := next(ctx, aggregateID)

			meter.Counter(checkedTotalCounter, "Total snapshot checked counter", labels).Inc()
			if err != nil {
				meter.Counter(checkedFailedCounter, "Failed snapshot checked counter", snapshotterErrorLabels(aggregateID, registry, err)).Inc()
				return versionRange, err
			}
			meter.Counter(checkedSuccessfulCounter, "Successful snapshot checked counter", labels).Inc()
			return versionRange, nil
		}
	}
}

func countTake(meter metrics.Meter, registry AggregateRegistry) snapshotter.TakeSnapshotMiddleware {
	return func(next snapshotter.TakeSnapshotFunc) snapshotter.TakeSnapshotFunc {
		return func(ctx context.Context, aggregateID golphin.AggregateID) error {
			labels := snapshotterLabels(aggregateID, registry)

			err := next(ctx, aggregateID)

			meter.Counter(takenTotalCounter, "Total snapshot taken counter", labels).Inc()
			if err != nil {
				meter.Counter(takenFailedCounter, "Failed snapshot taken counter", snapshotterErrorLabels(aggregateID, registry, err)).Inc()
				return err
			}
			meter.Counter(takenSuccessfulCounter, "Successful snapshot taken counter", labels).Inc()
			return nil
		}
	}
}
