package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	dispatcherDelayTimer     = "golphin.eventbus.event.dispatcher.delay.timer"
	dispatcherTotalTimer     = "golphin.eventbus.event.dispatcher.total.timer"
	dispatcherTotalCounter   = "golphin.eventbus.event.dispatcher.total.counter"
	dispatcherSuccessCounter = "golphin.eventbus.event.dispatcher.successful.counter"
	dispatcherFailedCounter  = "golphin.eventbus.event.dispatcher.failed.counter"
)

// TimingDispatcherMiddleware records the dispatch delay (dispatchedOn → now)
// and total dispatch duration.
func TimingDispatcherMiddleware(meter metrics.Meter) eventbus.DispatchMiddleware {
	return func(next eventbus.DispatchFunc) eventbus.DispatchFunc {
		return func(ctx context.Context, event eventbus.DispatchedEvent) error {
			labels := baseLabels(event)
			meter.Timer(dispatcherDelayTimer, "Delayed dispatched events timer", labels).
				Record(time.Since(event.DispatchedOn))

			start := time.Now()
			defer func() {
				meter.Timer(dispatcherTotalTimer, "Total dispatched events timer", labels).
					Record(time.Since(start))
			}()
			return next(ctx, event)
		}
	}
}

// CountingDispatcherMiddleware records total, successful and failed dispatch
// counters.
func CountingDispatcherMiddleware(meter metrics.Meter) eventbus.DispatchMiddleware {
	return func(next eventbus.DispatchFunc) eventbus.DispatchFunc {
		return func(ctx context.Context, event eventbus.DispatchedEvent) error {
			labels := baseLabels(event)
			err := next(ctx, event)

			meter.Counter(dispatcherTotalCounter, "Total dispatched events counter", labels).Inc()
			if err != nil {
				meter.Counter(dispatcherFailedCounter, "Failed dispatched events counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(dispatcherSuccessCounter, "Successful dispatched events counter", labels).Inc()
			}
			return err
		}
	}
}
