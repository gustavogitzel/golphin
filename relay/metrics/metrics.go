// Package metrics provides relay worker middlewares that report counters and
// timers through the framework's metrics.Meter facade.
package metrics

import (
	"context"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/relay"
)

const (
	batchTotalCounter      = "golphin.relay.batch.total.counter"
	batchSuccessfulCounter = "golphin.relay.batch.successful.counter"
	batchFailedCounter     = "golphin.relay.batch.failed.counter"
	entriesTotalCounter    = "golphin.relay.entries.total.counter"
	batchTotalTimer        = "golphin.relay.batch.total.timer"
)

const errorTypeLabel = "errorType"

// CountingWorkerMiddleware counts batches (total/successful/failed) and the
// total entries relayed.
func CountingWorkerMiddleware(meter metrics.Meter) relay.WorkerMiddleware {
	return func(next relay.WorkerExecuteFunc) relay.WorkerExecuteFunc {
		return func(ctx context.Context) (int, error) {
			n, err := next(ctx)

			meter.Counter(batchTotalCounter, "Total relay batch counter", noLabels()).Inc()
			if err != nil {
				meter.Counter(batchFailedCounter, "Failed relay batch counter", errorLabels(err)).Inc()
			} else {
				meter.Counter(batchSuccessfulCounter, "Successful relay batch counter", noLabels()).Inc()
				meter.Counter(entriesTotalCounter, "Total relayed entries counter", noLabels()).Add(float64(n))
			}
			return n, err
		}
	}
}

// TimingWorkerMiddleware records the duration of each batch.
func TimingWorkerMiddleware(meter metrics.Meter) relay.WorkerMiddleware {
	return func(next relay.WorkerExecuteFunc) relay.WorkerExecuteFunc {
		return func(ctx context.Context) (int, error) {
			start := time.Now()
			defer func() {
				meter.Timer(batchTotalTimer, "Total relay batch timer", noLabels()).Record(time.Since(start))
			}()
			return next(ctx)
		}
	}
}

func noLabels() metrics.MetricLabels {
	return metrics.MetricLabels{}
}

func errorLabels(err error) metrics.MetricLabels {
	return metrics.NewMetricLabels(metrics.MetricLabel{Name: errorTypeLabel, Value: reflect.TypeOf(err).String()})
}
