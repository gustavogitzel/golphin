package metrics

import (
	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/metrics"
)

// streamBaseLabels builds the metric labels for a dispatched event stream
// version: aggregate type.
func streamBaseLabels[ID golphin.AggregateID, E golphin.Event](dispatched eventbus.DispatchedEventStreamVersion[ID, E]) metrics.MetricLabels {
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: aggregateTypeLabel, Value: dispatched.AggregateKey.AggregateType},
	)
}
