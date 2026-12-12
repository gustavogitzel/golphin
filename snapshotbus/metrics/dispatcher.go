package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/snapshotbus"
)

const (
	dispatcherDelayTimer     = "golphin.snapshotbus.snapshot.dispatcher.delay.timer"
	dispatcherTotalTimer     = "golphin.snapshotbus.snapshot.dispatcher.total.timer"
	dispatcherTotalCounter   = "golphin.snapshotbus.snapshot.dispatcher.total.counter"
	dispatcherSuccessCounter = "golphin.snapshotbus.snapshot.dispatcher.successful.counter"
	dispatcherFailedCounter  = "golphin.snapshotbus.snapshot.dispatcher.failed.counter"
)

// TimingSnapshotDispatcherMiddleware records the dispatch delay (dispatchedOn →
// now) and total dispatch duration.
func TimingSnapshotDispatcherMiddleware[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](meter metrics.Meter) snapshotbus.SnapshotDispatcherMiddleware[ID, A] {
	return func(next snapshotbus.SnapshotDispatchFunc[ID, A]) snapshotbus.SnapshotDispatchFunc[ID, A] {
		return func(ctx context.Context, snapshot snapshotbus.DispatchedSnapshot[ID, A]) error {
			labels := baseLabels(snapshot)
			meter.Timer(dispatcherDelayTimer, "Delayed dispatched snapshots timer", labels).
				Record(time.Since(snapshot.DispatchedOn))

			start := time.Now()
			defer func() {
				meter.Timer(dispatcherTotalTimer, "Total dispatched snapshots timer", labels).
					Record(time.Since(start))
			}()
			return next(ctx, snapshot)
		}
	}
}

// CountingSnapshotDispatcherMiddleware records total, successful and failed
// dispatch counters.
func CountingSnapshotDispatcherMiddleware[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](meter metrics.Meter) snapshotbus.SnapshotDispatcherMiddleware[ID, A] {
	return func(next snapshotbus.SnapshotDispatchFunc[ID, A]) snapshotbus.SnapshotDispatchFunc[ID, A] {
		return func(ctx context.Context, snapshot snapshotbus.DispatchedSnapshot[ID, A]) error {
			labels := baseLabels(snapshot)
			err := next(ctx, snapshot)

			meter.Counter(dispatcherTotalCounter, "Total dispatched snapshots counter", labels).Inc()
			if err != nil {
				meter.Counter(dispatcherFailedCounter, "Failed dispatched snapshots counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(dispatcherSuccessCounter, "Successful dispatched snapshots counter", labels).Inc()
			}
			return err
		}
	}
}
