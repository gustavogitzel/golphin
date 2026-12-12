// Package metrics provides snapshotter middlewares that report counters and
// timers through the framework's metrics.Meter facade.
package metrics

import (
	"reflect"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	aggregateTypeLabel = "aggregateType"
	errorTypeLabel     = "errorType"
)

// AggregateRegistry is the minimal registry the metrics middleware consumes to
// resolve an aggregate id back to its aggregate name.
type AggregateRegistry interface {
	FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error)
}

// snapshotterLabels builds the labels shared by every snapshotter metric. The
// snapshotter is not bound to a single store, so (unlike the event/snapshot
// store metrics) there is no store label — only the aggregate type.
func snapshotterLabels(aggregateID golphin.AggregateID, registry AggregateRegistry) metrics.MetricLabels {
	name := reflect.TypeOf(aggregateID).String()
	if m, err := registry.FindByAggregateID(aggregateID); err == nil {
		name = m.Name
	}
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: aggregateTypeLabel, Value: name},
	)
}

// snapshotterErrorLabels adds the errorType label to the snapshotter labels.
func snapshotterErrorLabels(aggregateID golphin.AggregateID, registry AggregateRegistry, err error) metrics.MetricLabels {
	return snapshotterLabels(aggregateID, registry).With(metrics.MetricLabel{Name: errorTypeLabel, Value: reflect.TypeOf(err).String()})
}
