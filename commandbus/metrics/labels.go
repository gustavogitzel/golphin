package metrics

import (
	"fmt"
	"reflect"

	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	commandLabel       = "command"
	aggregateTypeLabel = "aggregateType"
	errorTypeLabel     = "errorType"
)

// baseLabels builds the fixed label set for command metrics. Custom labels
// (via metrics.MetricLabelProvider) are deliberately not merged: Prometheus
// requires a metric name to always carry the same label-name set, and
// per-command labels would make that set vary by command type, crashing
// MustRegister when a process dispatches/handles more than one command type.
func baseLabels(dispatched commandbus.DispatchedCommand) metrics.MetricLabels {
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: aggregateTypeLabel, Value: dispatched.AggregateMetadata.Name},
		metrics.MetricLabel{Name: commandLabel, Value: reflect.TypeOf(dispatched.Command).String()},
	)
}

// withError adds the error type label.
func withError(labels metrics.MetricLabels, err error) metrics.MetricLabels {
	return labels.With(metrics.MetricLabel{Name: errorTypeLabel, Value: fmt.Sprintf("%T", err)})
}
