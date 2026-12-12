// Package metrics provides snapshot bus middleware that records snapshot
// dispatch and handling timings and counters through the framework's
// metrics.Meter facade.
package metrics

import (
	"reflect"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/snapshotbus"
)

const (
	snapshotLabel      = "snapshot"
	aggregateTypeLabel = "aggregateType"
	errorTypeLabel     = "errorType"
)

// baseLabels builds the fixed label set for snapshot metrics: aggregate type
// and snapshot (root) type. Custom labels (via metrics.MetricLabelProvider) are
// deliberately not merged: Prometheus requires a metric name to always carry
// the same label-name set, and per-snapshot labels would make that set vary by
// root type, crashing MustRegister when a process handles more than one type.
func baseLabels[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](dispatched snapshotbus.DispatchedSnapshot[ID, A]) metrics.MetricLabels {
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: aggregateTypeLabel, Value: dispatched.AggregateKey.AggregateType},
		metrics.MetricLabel{Name: snapshotLabel, Value: reflect.TypeOf(dispatched.Snapshot.Root).String()},
	)
}

// withError appends the concrete error type as a label.
func withError(labels metrics.MetricLabels, err error) metrics.MetricLabels {
	return labels.With(metrics.MetricLabel{Name: errorTypeLabel, Value: reflect.TypeOf(err).String()})
}
