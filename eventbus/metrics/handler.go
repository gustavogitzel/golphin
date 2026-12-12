package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	handlerDelayTimer     = "golphin.eventbus.event.handler.delay.timer"
	handlerTotalTimer     = "golphin.eventbus.event.handler.total.timer"
	handlerTotalCounter   = "golphin.eventbus.event.handler.total.counter"
	handlerSuccessCounter = "golphin.eventbus.event.handler.successful.counter"
	handlerFailedCounter  = "golphin.eventbus.event.handler.failed.counter"
)

// TimingHandlerMiddleware records the handling delay (dispatchedOn → handledOn)
// and total handling duration.
func TimingHandlerMiddleware(meter metrics.Meter) eventbus.HandlerMiddleware {
	return func(next eventbus.HandleFunc) eventbus.HandleFunc {
		return func(ctx context.Context, event eventbus.HandledEvent) error {
			labels := baseLabels(event.Dispatched)
			meter.Timer(handlerDelayTimer, "Delayed handled events timer", labels).
				Record(event.HandledOn.Sub(event.Dispatched.DispatchedOn))

			start := time.Now()
			defer func() {
				meter.Timer(handlerTotalTimer, "Total handled events timer", labels).
					Record(time.Since(start))
			}()
			return next(ctx, event)
		}
	}
}

// CountingHandlerMiddleware records total, successful and failed handling
// counters.
func CountingHandlerMiddleware(meter metrics.Meter) eventbus.HandlerMiddleware {
	return func(next eventbus.HandleFunc) eventbus.HandleFunc {
		return func(ctx context.Context, event eventbus.HandledEvent) error {
			labels := baseLabels(event.Dispatched)
			err := next(ctx, event)

			meter.Counter(handlerTotalCounter, "Total handled events counter", labels).Inc()
			if err != nil {
				meter.Counter(handlerFailedCounter, "Failed handled events counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(handlerSuccessCounter, "Successful handled events counter", labels).Inc()
			}
			return err
		}
	}
}
