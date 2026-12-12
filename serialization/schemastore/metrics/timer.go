package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
)

const (
	registerTotalTimer = "golphin.serialization.schemastore.register.total.timer"
	getTotalTimer      = "golphin.serialization.schemastore.get.total.timer"
)

// TimingRegisterMiddleware records the schema registration duration.
func TimingRegisterMiddleware(meter metrics.Meter) schemastore.RegisterMiddleware {
	return func(next schemastore.RegisterFunc) schemastore.RegisterFunc {
		return func(ctx context.Context, key serialization.SchemaKey, definition serialization.SchemaDefinition, mode serialization.SchemaCompatibilityMode) error {
			start := time.Now()
			defer func() {
				meter.Timer(registerTotalTimer, "Total registered schemas timer", schemaStoreLabels(key)).
					Record(time.Since(start))
			}()
			return next(ctx, key, definition, mode)
		}
	}
}

// TimingGetMiddleware records the schema retrieval duration.
func TimingGetMiddleware(meter metrics.Meter) schemastore.GetMiddleware {
	return func(next schemastore.GetFunc) schemastore.GetFunc {
		return func(ctx context.Context, key serialization.SchemaKey) (serialization.SchemaDefinition, error) {
			start := time.Now()
			defer func() {
				meter.Timer(getTotalTimer, "Total retrieved schemas timer", schemaStoreLabels(key)).
					Record(time.Since(start))
			}()
			return next(ctx, key)
		}
	}
}
