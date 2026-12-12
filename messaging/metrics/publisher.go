package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	publisherTotalCounter      = "golphin.messaging.publisher.total.counter"
	publisherSuccessfulCounter = "golphin.messaging.publisher.successful.counter"
	publisherFailedCounter     = "golphin.messaging.publisher.failed.counter"
	publisherDelayTimer        = "golphin.messaging.publisher.delay.timer"
	publisherTotalTimer        = "golphin.messaging.publisher.total.timer"
)

// CountingPublisherMiddleware counts successful, failed and total publishes.
func CountingPublisherMiddleware(meter metrics.Meter) messaging.PublisherMiddleware {
	return func(next messaging.PublishFunc) messaging.PublishFunc {
		return func(ctx context.Context, id messaging.MessagePublisherID, endpoint messaging.Endpoint, msg messaging.Message) error {
			labels := publisherLabels(endpoint)

			err := next(ctx, id, endpoint, msg)

			meter.Counter(publisherTotalCounter, "Total message published counter", labels).Inc()
			if err != nil {
				meter.Counter(publisherFailedCounter, "Failed message published counter", publisherErrorLabels(endpoint, err)).Inc()
			} else {
				meter.Counter(publisherSuccessfulCounter, "Successful message published counter", labels).Inc()
			}
			return err
		}
	}
}

// TimingPublisherMiddleware records the publish delay (since the message was
// created) and the total publish duration.
func TimingPublisherMiddleware(meter metrics.Meter) messaging.PublisherMiddleware {
	return func(next messaging.PublishFunc) messaging.PublishFunc {
		return func(ctx context.Context, id messaging.MessagePublisherID, endpoint messaging.Endpoint, msg messaging.Message) error {
			labels := publisherLabels(endpoint)

			meter.Timer(publisherDelayTimer, "Delayed message published timer", labels).Record(time.Since(msg.Timestamp))

			start := time.Now()
			defer func() {
				meter.Timer(publisherTotalTimer, "Total message published timer", labels).Record(time.Since(start))
			}()
			return next(ctx, id, endpoint, msg)
		}
	}
}
