package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/snapshotbus"
)

const (
	handlerDelayTimer     = "golphin.snapshotbus.snapshot.handler.delay.timer"
	handlerTotalTimer     = "golphin.snapshotbus.snapshot.handler.total.timer"
	handlerTotalCounter   = "golphin.snapshotbus.snapshot.handler.total.counter"
	handlerSuccessCounter = "golphin.snapshotbus.snapshot.handler.successful.counter"
	handlerFailedCounter  = "golphin.snapshotbus.snapshot.handler.failed.counter"
)

// TimingSnapshotHandlerMiddleware records the handling delay (dispatchedOn →
// handledOn) and total handling duration.
func TimingSnapshotHandlerMiddleware[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](meter metrics.Meter) snapshotbus.SnapshotHandlerMiddleware[ID, A] {
	return func(next snapshotbus.SnapshotHandleFunc[ID, A]) snapshotbus.SnapshotHandleFunc[ID, A] {
		return func(ctx context.Context, snapshot snapshotbus.HandledSnapshot[ID, A]) error {
			labels := baseLabels(snapshot.Dispatched)
			meter.Timer(handlerDelayTimer, "Delayed handled snapshots timer", labels).
				Record(snapshot.HandledOn.Sub(snapshot.Dispatched.DispatchedOn))

			start := time.Now()
			defer func() {
				meter.Timer(handlerTotalTimer, "Total handled snapshots timer", labels).
					Record(time.Since(start))
			}()
			return next(ctx, snapshot)
		}
	}
}

// CountingSnapshotHandlerMiddleware records total, successful and failed
// handling counters.
func CountingSnapshotHandlerMiddleware[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](meter metrics.Meter) snapshotbus.SnapshotHandlerMiddleware[ID, A] {
	return func(next snapshotbus.SnapshotHandleFunc[ID, A]) snapshotbus.SnapshotHandleFunc[ID, A] {
		return func(ctx context.Context, snapshot snapshotbus.HandledSnapshot[ID, A]) error {
			labels := baseLabels(snapshot.Dispatched)
			err := next(ctx, snapshot)

			meter.Counter(handlerTotalCounter, "Total handled snapshots counter", labels).Inc()
			if err != nil {
				meter.Counter(handlerFailedCounter, "Failed handled snapshots counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(handlerSuccessCounter, "Successful handled snapshots counter", labels).Inc()
			}
			return err
		}
	}
}
