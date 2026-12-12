// Package metrics provides mutex middlewares that report counters and timers
// through the framework's metrics.Meter facade.
package metrics

import (
	"reflect"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/mutex"
)

const (
	resourceTypeLabel = "resourceType"
	errorTypeLabel    = "errorType"
)

// mutexLabels builds the labels shared by every mutex metric.
func mutexLabels(resourceKey mutex.ResourceKey) metrics.MetricLabels {
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: resourceTypeLabel, Value: string(resourceKey.Type)},
	)
}

// mutexErrorLabels adds the errorType label to the mutex labels.
func mutexErrorLabels(resourceKey mutex.ResourceKey, err error) metrics.MetricLabels {
	return mutexLabels(resourceKey).With(metrics.MetricLabel{Name: errorTypeLabel, Value: reflect.TypeOf(err).String()})
}
