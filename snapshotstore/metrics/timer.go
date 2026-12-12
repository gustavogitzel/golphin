package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

const (
	saveTotalTimer        = "golphin.snapshotstore.snapshot.save.total.timer"
	findTotalTimer        = "golphin.snapshotstore.snapshot.find.total.timer"
	versionFindTotalTimer = "golphin.snapshotstore.snapshot.version.find.total.timer"
	removeTotalTimer      = "golphin.snapshotstore.snapshot.remove.total.timer"
)

// TimingMiddleware returns a snapshot store decorator that records the duration
// of save, find, remove and find-latest-version operations.
func TimingMiddleware(meter metrics.Meter, registry AggregateRegistry) snapshotstore.SnapshotStoreMiddleware {
	return snapshotstore.SnapshotStoreMiddleware{
		SaveSnapshot:      timeSave(meter, registry),
		FindSnapshot:      timeFind(meter, registry),
		RemoveSnapshot:    timeRemove(meter, registry),
		FindLatestVersion: timeFindLatest(meter, registry),
	}
}

func timeSave(meter metrics.Meter, registry AggregateRegistry) snapshotstore.SaveMiddleware {
	return func(next snapshotstore.SaveFunc) snapshotstore.SaveFunc {
		return func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID, raw snapshotstore.RawAggregateSnapshot) error {
			labels := streamLabels(id, aggregateID, registry)
			start := time.Now()
			defer func() {
				meter.Timer(saveTotalTimer, "Total snapshot save timer", labels).Record(time.Since(start))
			}()
			return next(ctx, id, aggregateID, raw)
		}
	}
}

func timeFind(meter metrics.Meter, registry AggregateRegistry) snapshotstore.FindMiddleware {
	return func(next snapshotstore.FindFunc) snapshotstore.FindFunc {
		return func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID) (*snapshotstore.RawAggregateSnapshot, error) {
			labels := streamLabels(id, aggregateID, registry)
			start := time.Now()
			defer func() {
				meter.Timer(findTotalTimer, "Total snapshot find timer", labels).Record(time.Since(start))
			}()
			return next(ctx, id, aggregateID)
		}
	}
}

func timeRemove(meter metrics.Meter, registry AggregateRegistry) snapshotstore.RemoveMiddleware {
	return func(next snapshotstore.RemoveFunc) snapshotstore.RemoveFunc {
		return func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID, version *golphin.Version) error {
			labels := streamLabels(id, aggregateID, registry)
			start := time.Now()
			defer func() {
				meter.Timer(removeTotalTimer, "Total snapshot remove timer", labels).Record(time.Since(start))
			}()
			return next(ctx, id, aggregateID, version)
		}
	}
}

func timeFindLatest(meter metrics.Meter, registry AggregateRegistry) snapshotstore.FindLatestMiddleware {
	return func(next snapshotstore.FindLatestFunc) snapshotstore.FindLatestFunc {
		return func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID) (golphin.Version, error) {
			labels := streamLabels(id, aggregateID, registry)
			start := time.Now()
			defer func() {
				meter.Timer(versionFindTotalTimer, "Total found version timer", labels).Record(time.Since(start))
			}()
			return next(ctx, id, aggregateID)
		}
	}
}
