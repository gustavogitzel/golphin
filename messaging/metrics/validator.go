package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	validateTotalCounter      = "golphin.messaging.validate.total.counter"
	validateSuccessfulCounter = "golphin.messaging.validate.successful.counter"
	validateFailedCounter     = "golphin.messaging.validate.failed.counter"
	validateTotalTimer        = "golphin.messaging.validate.total.timer"
)

// CountingEndpointValidatorMiddleware counts successful, failed and total
// endpoint validations.
func CountingEndpointValidatorMiddleware(meter metrics.Meter) messaging.EndpointValidatorMiddleware {
	return func(next messaging.ValidateFunc) messaging.ValidateFunc {
		return func(ctx context.Context, endpoint messaging.Endpoint) error {
			labels := endpointValidatorLabels(endpoint)

			err := next(ctx, endpoint)

			meter.Counter(validateTotalCounter, "Total endpoint validation counter", labels).Inc()
			if err != nil {
				meter.Counter(validateFailedCounter, "Failed endpoint validation counter", endpointValidatorErrorLabels(endpoint, err)).Inc()
			} else {
				meter.Counter(validateSuccessfulCounter, "Successful endpoint validation counter", labels).Inc()
			}
			return err
		}
	}
}

// TimingEndpointValidatorMiddleware records the endpoint validation duration.
func TimingEndpointValidatorMiddleware(meter metrics.Meter) messaging.EndpointValidatorMiddleware {
	return func(next messaging.ValidateFunc) messaging.ValidateFunc {
		return func(ctx context.Context, endpoint messaging.Endpoint) error {
			labels := endpointValidatorLabels(endpoint)

			start := time.Now()
			defer func() {
				meter.Timer(validateTotalTimer, "Total endpoint validation timer", labels).Record(time.Since(start))
			}()
			return next(ctx, endpoint)
		}
	}
}
