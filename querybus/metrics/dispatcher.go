package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/querybus"
)

const (
	dispatcherDelayTimer     = "golphin.querybus.query.dispatcher.delay.timer"
	dispatcherTotalTimer     = "golphin.querybus.query.dispatcher.total.timer"
	dispatcherTotalCounter   = "golphin.querybus.query.dispatcher.total.counter"
	dispatcherSuccessCounter = "golphin.querybus.query.dispatcher.successful.counter"
	dispatcherFailedCounter  = "golphin.querybus.query.dispatcher.failed.counter"
)

// TimingDispatcherMiddleware records the dispatch delay (dispatch → execution)
// and the total dispatch time.
func TimingDispatcherMiddleware(meter metrics.Meter) querybus.DispatchMiddleware {
	return func(next querybus.DispatchFunc) querybus.DispatchFunc {
		return func(ctx context.Context, q querybus.DispatchedQuery) (any, error) {
			labels := baseLabels(q)

			meter.Timer(dispatcherDelayTimer, "Delayed dispatched queries timer", labels).
				Record(time.Since(q.DispatchedOn))

			start := time.Now()
			defer func() {
				meter.Timer(dispatcherTotalTimer, "Total dispatched queries timer", labels).
					Record(time.Since(start))
			}()
			return next(ctx, q)
		}
	}
}

// CountingDispatcherMiddleware counts successful, failed and total dispatches.
func CountingDispatcherMiddleware(meter metrics.Meter) querybus.DispatchMiddleware {
	return func(next querybus.DispatchFunc) querybus.DispatchFunc {
		return func(ctx context.Context, q querybus.DispatchedQuery) (any, error) {
			labels := baseLabels(q)

			result, err := next(ctx, q)

			meter.Counter(dispatcherTotalCounter, "Total dispatched queries counter", labels).Inc()
			if err != nil {
				meter.Counter(dispatcherFailedCounter, "Failed dispatched queries counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(dispatcherSuccessCounter, "Successful dispatched queries counter", labels).Inc()
			}
			return result, err
		}
	}
}
