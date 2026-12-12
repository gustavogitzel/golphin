package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/querybus"
)

const (
	handlerDelayTimer     = "golphin.querybus.query.handler.delay.timer"
	handlerTotalTimer     = "golphin.querybus.query.handler.total.timer"
	handlerTotalCounter   = "golphin.querybus.query.handler.total.counter"
	handlerSuccessCounter = "golphin.querybus.query.handler.successful.counter"
	handlerFailedCounter  = "golphin.querybus.query.handler.failed.counter"
)

// TimingHandlerMiddleware records the handling delay (dispatch → handling) and
// the total handling time.
func TimingHandlerMiddleware(meter metrics.Meter) querybus.HandlerMiddleware {
	return func(next querybus.HandleFunc) querybus.HandleFunc {
		return func(ctx context.Context, q querybus.HandledQuery) (any, error) {
			labels := baseLabels(q.Dispatched)

			meter.Timer(handlerDelayTimer, "Delayed handled queries timer", labels).
				Record(q.HandledOn.Sub(q.Dispatched.DispatchedOn))

			start := time.Now()
			defer func() {
				meter.Timer(handlerTotalTimer, "Total handled queries timer", labels).
					Record(time.Since(start))
			}()
			return next(ctx, q)
		}
	}
}

// CountingHandlerMiddleware counts successful, failed and total handlings.
func CountingHandlerMiddleware(meter metrics.Meter) querybus.HandlerMiddleware {
	return func(next querybus.HandleFunc) querybus.HandleFunc {
		return func(ctx context.Context, q querybus.HandledQuery) (any, error) {
			labels := baseLabels(q.Dispatched)

			result, err := next(ctx, q)

			meter.Counter(handlerTotalCounter, "Total handled queries counter", labels).Inc()
			if err != nil {
				meter.Counter(handlerFailedCounter, "Failed handled queries counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(handlerSuccessCounter, "Successful handled queries counter", labels).Inc()
			}
			return result, err
		}
	}
}
