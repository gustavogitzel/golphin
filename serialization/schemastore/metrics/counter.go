package metrics

import (
	"context"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
)

const (
	registerTotalCounter      = "golphin.serialization.schemastore.register.total.counter"
	registerSuccessfulCounter = "golphin.serialization.schemastore.register.successful.counter"
	registerFailedCounter     = "golphin.serialization.schemastore.register.failed.counter"
	getTotalCounter           = "golphin.serialization.schemastore.get.total.counter"
	getSuccessfulCounter      = "golphin.serialization.schemastore.get.successful.counter"
	getFailedCounter          = "golphin.serialization.schemastore.get.failed.counter"
)

// CountingRegisterMiddleware counts total, successful and failed schema
// registrations.
func CountingRegisterMiddleware(meter metrics.Meter) schemastore.RegisterMiddleware {
	return func(next schemastore.RegisterFunc) schemastore.RegisterFunc {
		return func(ctx context.Context, key serialization.SchemaKey, definition serialization.SchemaDefinition, mode serialization.SchemaCompatibilityMode) error {
			labels := schemaStoreLabels(key)
			err := next(ctx, key, definition, mode)

			meter.Counter(registerTotalCounter, "Total registered schemas counter", labels).Inc()
			if err != nil {
				meter.Counter(registerFailedCounter, "Failed registered schemas counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(registerSuccessfulCounter, "Successful registered schemas counter", labels).Inc()
			}
			return err
		}
	}
}

// CountingGetMiddleware counts total, successful and failed schema retrievals.
func CountingGetMiddleware(meter metrics.Meter) schemastore.GetMiddleware {
	return func(next schemastore.GetFunc) schemastore.GetFunc {
		return func(ctx context.Context, key serialization.SchemaKey) (serialization.SchemaDefinition, error) {
			labels := schemaStoreLabels(key)
			definition, err := next(ctx, key)

			meter.Counter(getTotalCounter, "Total retrieved schemas counter", labels).Inc()
			if err != nil {
				meter.Counter(getFailedCounter, "Failed retrieved schemas counter", withError(labels, err)).Inc()
			} else {
				meter.Counter(getSuccessfulCounter, "Successful retrieved schemas counter", labels).Inc()
			}
			return definition, err
		}
	}
}
