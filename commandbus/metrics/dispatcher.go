package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	dispatcherDelayTimer     = "golphin.commandbus.command.dispatcher.delay.timer"
	dispatcherTotalTimer     = "golphin.commandbus.command.dispatcher.total.timer"
	dispatcherTotalCounter   = "golphin.commandbus.command.dispatcher.total.counter"
	dispatcherSuccessCounter = "golphin.commandbus.command.dispatcher.successful.counter"
	dispatcherFailedCounter  = "golphin.commandbus.command.dispatcher.failed.counter"
)

// TimingDispatcherMiddleware records the dispatch delay (dispatch → execution)
// and the total dispatch time.
func TimingDispatcherMiddleware(meter metrics.Meter) commandbus.DispatchMiddleware {
	return func(next commandbus.DispatchFunc) commandbus.DispatchFunc {
		return func(ctx context.Context, c commandbus.DispatchedCommand) (any, error) {
			labels := baseLabels(c)

			meter.Timer(dispatcherDelayTimer, "Delayed dispatched commands timer", labels).
				Record(time.Since(c.DispatchedOn))

			start := time.Now()
			defer func() {
				meter.Timer(dispatcherTotalTimer, "Total dispatched commands timer", labels).
					Record(time.Since(start))
			}()
			return next(ctx, c)
		}
	}
}

// CountingDispatcherMiddleware counts successful, failed and total dispatches.
func CountingDispatcherMiddleware(meter metrics.Meter) commandbus.DispatchMiddleware {
	return func(next commandbus.DispatchFunc) commandbus.DispatchFunc {
		return func(ctx context.Context, c commandbus.DispatchedCommand) (any, error) {
			labels := baseLabels(c)

			result, err := next(ctx, c)

			meter.Counter(dispatcherTotalCounter, "Total dispatched commands counter", labels).Inc()
			if err != nil {
				meter.Counter(dispatcherFailedCounter, "Failed dispatched commands counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(dispatcherSuccessCounter, "Successful dispatched commands counter", labels).Inc()
			}
			return result, err
		}
	}
}
