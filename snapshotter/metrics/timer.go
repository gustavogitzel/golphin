package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/snapshotter"
)

const (
	checkedTotalTimer = "golphin.snapshotter.snapshot.checked.total.timer"
	takenTotalTimer   = "golphin.snapshotter.snapshot.taken.total.timer"
)

// TimingMiddleware returns a snapshotter decorator that records the duration of
// the check and take operations.
func TimingMiddleware(meter metrics.Meter, registry AggregateRegistry) snapshotter.SnapshotterMiddleware {
	return snapshotter.SnapshotterMiddleware{
		CheckSnapshot: timeCheck(meter, registry),
		TakeSnapshot:  timeTake(meter, registry),
	}
}

func timeCheck(meter metrics.Meter, registry AggregateRegistry) snapshotter.CheckSnapshotMiddleware {
	return func(next snapshotter.CheckSnapshotFunc) snapshotter.CheckSnapshotFunc {
		return func(ctx context.Context, aggregateID golphin.AggregateID) (golphin.VersionRange, error) {
			labels := snapshotterLabels(aggregateID, registry)
			start := time.Now()
			defer func() {
				meter.Timer(checkedTotalTimer, "Total snapshot checked timer", labels).Record(time.Since(start))
			}()
			return next(ctx, aggregateID)
		}
	}
}

func timeTake(meter metrics.Meter, registry AggregateRegistry) snapshotter.TakeSnapshotMiddleware {
	return func(next snapshotter.TakeSnapshotFunc) snapshotter.TakeSnapshotFunc {
		return func(ctx context.Context, aggregateID golphin.AggregateID) error {
			labels := snapshotterLabels(aggregateID, registry)
			start := time.Now()
			defer func() {
				meter.Timer(takenTotalTimer, "Total snapshot taken timer", labels).Record(time.Since(start))
			}()
			return next(ctx, aggregateID)
		}
	}
}
