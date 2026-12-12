// Package metrics provides snapshot store middlewares that report counters and
// timers through the framework's metrics.Meter facade.
package metrics

import (
	"reflect"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

const (
	snapshotStoreLabel = "snapshotStore"
	aggregateTypeLabel = "aggregateType"
	errorTypeLabel     = "errorType"
)

// AggregateRegistry is the minimal registry the metrics middleware consumes to
// resolve an aggregate id back to its aggregate name.
type AggregateRegistry interface {
	FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error)
}

// streamLabels builds the labels shared by every snapshot store metric.
// The per-root custom labels are not ported: the middleware is
// type-erased and does not extract aggregate root metric labels.
func streamLabels(id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID, registry AggregateRegistry) metrics.MetricLabels {
	name := reflect.TypeOf(aggregateID).String()
	if m, err := registry.FindByAggregateID(aggregateID); err == nil {
		name = m.Name
	}
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: snapshotStoreLabel, Value: id.String()},
		metrics.MetricLabel{Name: aggregateTypeLabel, Value: name},
	)
}

func streamErrorLabels(id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID, registry AggregateRegistry, err error) metrics.MetricLabels {
	return streamLabels(id, aggregateID, registry).With(metrics.MetricLabel{Name: errorTypeLabel, Value: reflect.TypeOf(err).String()})
}
