package metrics

import (
	"fmt"
	"reflect"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/querybus"
)

const (
	queryLabel     = "query"
	errorTypeLabel = "errorType"
)

// baseLabels builds the fixed label set for query metrics. Custom labels
// (via metrics.MetricLabelProvider) are deliberately not merged: Prometheus
// requires a metric name to always carry the same label-name set, and
// per-query labels would make that set vary by query type, crashing
// MustRegister when a process dispatches/handles more than one query type.
func baseLabels(dispatched querybus.DispatchedQuery) metrics.MetricLabels {
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: queryLabel, Value: reflect.TypeOf(dispatched.Query).String()},
	)
}

// withError adds the error type label.
func withError(labels metrics.MetricLabels, err error) metrics.MetricLabels {
	return labels.With(metrics.MetricLabel{Name: errorTypeLabel, Value: fmt.Sprintf("%T", err)})
}
