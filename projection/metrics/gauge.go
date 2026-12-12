package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/projection"
)

const (
	lagGauge           = "golphin.projection.lag.gauge"
	checkpointAgeGauge = "golphin.projection.checkpoint.age.gauge"
)

// GaugeProjectionMiddleware reports the projection lag (head - checkpoint) and
// the checkpoint age after each poll cycle, labelled by subscription. It
// requires a source that implements projection.HeadProvider; the caller wires it
// conditionally (sources without a head simply don't get the gauges). Stats are
// best-effort: a Head or Get error leaves the gauges at their last value.
func GaugeProjectionMiddleware(meter metrics.Meter, checkpoints projection.CheckpointStore, head projection.HeadProvider) projection.MiddlewareFactory {
	return func(name projection.SubscriptionName) projection.Middleware {
		labels := subscriptionLabels(string(name))
		lagG := meter.Gauge(lagGauge, "Projection lag (head - checkpoint)", labels)
		ageG := meter.Gauge(checkpointAgeGauge, "Checkpoint age in seconds", labels)
		return func(next projection.ExecuteFunc) projection.ExecuteFunc {
			return func(ctx context.Context) (int, error) {
				n, err := next(ctx)

				h, herr := head.Head(ctx)
				if herr != nil {
					return n, err
				}
				cp, cerr := checkpoints.Get(ctx, name)
				if cerr != nil {
					return n, err
				}
				lagG.Set(float64(h - cp.LastGlobalID))
				age := 0.0
				if !cp.UpdatedAt.IsZero() {
					age = time.Since(cp.UpdatedAt).Seconds()
				}
				ageG.Set(age)

				return n, err
			}
		}
	}
}
