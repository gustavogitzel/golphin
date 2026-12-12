package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	streamHandlerDelayTimer     = "golphin.eventbus.eventstream.handler.delay.timer"
	streamHandlerTotalTimer     = "golphin.eventbus.eventstream.handler.total.timer"
	streamHandlerTotalCounter   = "golphin.eventbus.eventstream.handler.total.counter"
	streamHandlerSuccessCounter = "golphin.eventbus.eventstream.handler.successful.counter"
	streamHandlerFailedCounter  = "golphin.eventbus.eventstream.handler.failed.counter"
)

// TimingEventStreamHandlerMiddleware records the handling delay (dispatchedOn →
// handledOn) and total handling duration.
func TimingEventStreamHandlerMiddleware[ID golphin.AggregateID, E golphin.Event](meter metrics.Meter) eventbus.EventStreamHandlerMiddleware[ID, E] {
	return func(next eventbus.EventStreamHandleFunc[ID, E]) eventbus.EventStreamHandleFunc[ID, E] {
		return func(ctx context.Context, esv eventbus.HandledEventStreamVersion[ID, E]) error {
			labels := streamBaseLabels(esv.Dispatched)
			meter.Timer(streamHandlerDelayTimer, "Delayed handled event streams timer", labels).
				Record(esv.HandledOn.Sub(esv.Dispatched.DispatchedOn))

			start := time.Now()
			defer func() {
				meter.Timer(streamHandlerTotalTimer, "Total handled event streams timer", labels).
					Record(time.Since(start))
			}()
			return next(ctx, esv)
		}
	}
}

// CountingEventStreamHandlerMiddleware records total, successful and failed
// handling counters.
func CountingEventStreamHandlerMiddleware[ID golphin.AggregateID, E golphin.Event](meter metrics.Meter) eventbus.EventStreamHandlerMiddleware[ID, E] {
	return func(next eventbus.EventStreamHandleFunc[ID, E]) eventbus.EventStreamHandleFunc[ID, E] {
		return func(ctx context.Context, esv eventbus.HandledEventStreamVersion[ID, E]) error {
			labels := streamBaseLabels(esv.Dispatched)
			err := next(ctx, esv)

			meter.Counter(streamHandlerTotalCounter, "Total handled event streams counter", labels).Inc()
			if err != nil {
				meter.Counter(streamHandlerFailedCounter, "Failed handled event streams counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(streamHandlerSuccessCounter, "Successful handled event streams counter", labels).Inc()
			}
			return err
		}
	}
}
