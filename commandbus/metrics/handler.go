package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	handlerDelayTimer     = "golphin.commandbus.command.handler.delay.timer"
	handlerTotalTimer     = "golphin.commandbus.command.handler.total.timer"
	handlerTotalCounter   = "golphin.commandbus.command.handler.total.counter"
	handlerSuccessCounter = "golphin.commandbus.command.handler.successful.counter"
	handlerFailedCounter  = "golphin.commandbus.command.handler.failed.counter"
)

// TimingHandlerMiddleware records the handling delay (dispatch → handling) and
// the total handling time.
func TimingHandlerMiddleware(meter metrics.Meter) commandbus.HandlerMiddleware {
	return func(next commandbus.HandleFunc) commandbus.HandleFunc {
		return func(ctx context.Context, c commandbus.HandledCommand) (any, error) {
			labels := baseLabels(c.Dispatched)

			meter.Timer(handlerDelayTimer, "Delayed handled commands timer", labels).
				Record(c.HandledOn.Sub(c.Dispatched.DispatchedOn))

			start := time.Now()
			defer func() {
				meter.Timer(handlerTotalTimer, "Total handled commands timer", labels).
					Record(time.Since(start))
			}()
			return next(ctx, c)
		}
	}
}

// CountingHandlerMiddleware counts successful, failed and total handlings.
func CountingHandlerMiddleware(meter metrics.Meter) commandbus.HandlerMiddleware {
	return func(next commandbus.HandleFunc) commandbus.HandleFunc {
		return func(ctx context.Context, c commandbus.HandledCommand) (any, error) {
			labels := baseLabels(c.Dispatched)

			result, err := next(ctx, c)

			meter.Counter(handlerTotalCounter, "Total handled commands counter", labels).Inc()
			if err != nil {
				meter.Counter(handlerFailedCounter, "Failed handled commands counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(handlerSuccessCounter, "Successful handled commands counter", labels).Inc()
			}
			return result, err
		}
	}
}
