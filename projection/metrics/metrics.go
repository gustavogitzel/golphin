// Package metrics provides projection middlewares that report counters, timers
// and gauges through the framework's metrics.Meter facade, mirroring
// relay/metrics.
package metrics

import (
	"context"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/projection"
)

const (
	eventsTotalCounter = "golphin.projection.events.total.counter"
	failedCounter      = "golphin.projection.failed.counter"
	batchTotalTimer    = "golphin.projection.batch.duration.timer"
)

const (
	subscriptionLabel = "subscription"
	errorTypeLabel    = "errorType"
)

func subscriptionLabels(name string) metrics.MetricLabels {
	return metrics.NewMetricLabels(metrics.MetricLabel{Name: subscriptionLabel, Value: name})
}

// CountingProjectionMiddleware counts applied events (on success) and failed
// batches (on error), labelled by subscription.
func CountingProjectionMiddleware(meter metrics.Meter) projection.MiddlewareFactory {
	return func(name projection.SubscriptionName) projection.Middleware {
		labels := subscriptionLabels(string(name))
		return func(next projection.ExecuteFunc) projection.ExecuteFunc {
			return func(ctx context.Context) (int, error) {
				n, err := next(ctx)
				if err != nil {
					errLabels := labels.With(metrics.MetricLabel{Name: errorTypeLabel, Value: reflect.TypeOf(err).String()})
					meter.Counter(failedCounter, "Failed projection batches", errLabels).Inc()
				} else {
					meter.Counter(eventsTotalCounter, "Applied projection events", labels).Add(float64(n))
				}
				return n, err
			}
		}
	}
}

// TimingProjectionMiddleware records the duration of each poll cycle, labelled
// by subscription.
func TimingProjectionMiddleware(meter metrics.Meter) projection.MiddlewareFactory {
	return func(name projection.SubscriptionName) projection.Middleware {
		labels := subscriptionLabels(string(name))
		return func(next projection.ExecuteFunc) projection.ExecuteFunc {
			return func(ctx context.Context) (int, error) {
				start := time.Now()
				defer func() {
					meter.Timer(batchTotalTimer, "Projection batch duration", labels).Record(time.Since(start))
				}()
				return next(ctx)
			}
		}
	}
}
