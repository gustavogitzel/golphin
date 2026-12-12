package metrics

import (
	"context"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/relay"
)

const (
	outboxSizeGauge = "golphin.relay.outbox.size.gauge"
	outboxLagGauge  = "golphin.relay.outbox.lag.gauge"
)

// GaugeWorkerMiddleware reports the outbox size and lag gauges after each
// batch. It requires a store that implements relay.StatsProvider; the caller
// wires it conditionally (stores without stats simply don't get the gauges).
// Stats are best-effort: a Stats error leaves the gauges at their last value.
func GaugeWorkerMiddleware(meter metrics.Meter, store relay.StatsProvider) relay.WorkerMiddleware {
	sizeGauge := meter.Gauge(outboxSizeGauge, "Pending relay outbox entries", noLabels())
	lagGauge := meter.Gauge(outboxLagGauge, "Highest relay outbox id", noLabels())
	return func(next relay.WorkerExecuteFunc) relay.WorkerExecuteFunc {
		return func(ctx context.Context) (int, error) {
			n, err := next(ctx)
			if stats, serr := store.Stats(ctx); serr == nil {
				sizeGauge.Set(float64(stats.Size))
				lagGauge.Set(float64(stats.Lag))
			}
			return n, err
		}
	}
}
