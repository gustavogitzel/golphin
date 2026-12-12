// Package metrics provides event bus middleware that records event dispatch and
// handling timings and counters through the framework's metrics.Meter facade.
package metrics

import (
	"fmt"
	"reflect"

	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	eventLabel         = "event"
	aggregateTypeLabel = "aggregateType"
	errorTypeLabel     = "errorType"
)

// baseLabels builds the fixed label set for event metrics: aggregate type and
// event type. Custom labels (via metrics.MetricLabelProvider) are deliberately
// not merged: Prometheus requires a metric name to always carry the same
// label-name set, and per-event labels would make that set vary by event type,
// crashing MustRegister when a process dispatches/handles more than one type.
func baseLabels(dispatched eventbus.DispatchedEvent) metrics.MetricLabels {
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: aggregateTypeLabel, Value: dispatched.AggregateKey.AggregateType},
		metrics.MetricLabel{Name: eventLabel, Value: reflect.TypeOf(dispatched.Event).String()},
	)
}

// withError appends the concrete error type as a label.
func withError(labels metrics.MetricLabels, err error) metrics.MetricLabels {
	return labels.With(metrics.MetricLabel{Name: errorTypeLabel, Value: fmt.Sprintf("%T", err)})
}
