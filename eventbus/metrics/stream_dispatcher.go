package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	streamDispatcherDelayTimer     = "golphin.eventbus.eventstream.dispatcher.delay.timer"
	streamDispatcherTotalTimer     = "golphin.eventbus.eventstream.dispatcher.total.timer"
	streamDispatcherTotalCounter   = "golphin.eventbus.eventstream.dispatcher.total.counter"
	streamDispatcherSuccessCounter = "golphin.eventbus.eventstream.dispatcher.successful.counter"
	streamDispatcherFailedCounter  = "golphin.eventbus.eventstream.dispatcher.failed.counter"
)

// TimingEventStreamDispatcherMiddleware records the dispatch delay (dispatchedOn
// → now) and total dispatch duration.
func TimingEventStreamDispatcherMiddleware[ID golphin.AggregateID, E golphin.Event](meter metrics.Meter) eventbus.EventStreamDispatcherMiddleware[ID, E] {
	return func(next eventbus.EventStreamDispatchFunc[ID, E]) eventbus.EventStreamDispatchFunc[ID, E] {
		return func(ctx context.Context, esv eventbus.DispatchedEventStreamVersion[ID, E]) error {
			labels := streamBaseLabels(esv)
			meter.Timer(streamDispatcherDelayTimer, "Delayed dispatched event streams timer", labels).
				Record(time.Since(esv.DispatchedOn))

			start := time.Now()
			defer func() {
				meter.Timer(streamDispatcherTotalTimer, "Total dispatched event streams timer", labels).
					Record(time.Since(start))
			}()
			return next(ctx, esv)
		}
	}
}

// CountingEventStreamDispatcherMiddleware records total, successful and failed
// dispatch counters.
func CountingEventStreamDispatcherMiddleware[ID golphin.AggregateID, E golphin.Event](meter metrics.Meter) eventbus.EventStreamDispatcherMiddleware[ID, E] {
	return func(next eventbus.EventStreamDispatchFunc[ID, E]) eventbus.EventStreamDispatchFunc[ID, E] {
		return func(ctx context.Context, esv eventbus.DispatchedEventStreamVersion[ID, E]) error {
			labels := streamBaseLabels(esv)
			err := next(ctx, esv)

			meter.Counter(streamDispatcherTotalCounter, "Total dispatched event streams counter", labels).Inc()
			if err != nil {
				meter.Counter(streamDispatcherFailedCounter, "Failed dispatched event streams counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(streamDispatcherSuccessCounter, "Successful dispatched event streams counter", labels).Inc()
			}
			return err
		}
	}
}
