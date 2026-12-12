package metrics

import (
	"fmt"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
)

const (
	typeLabel      = "type"
	encodingLabel  = "encoding"
	providerLabel  = "provider"
	errorTypeLabel = "errorType"
)

// serializerLabels builds labels for a serialized value. encoding/provider are
// derived from the resulting SerializedData (empty on error).
func serializerLabels(v any, data serialization.SerializedData) metrics.MetricLabels {
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: typeLabel, Value: fmt.Sprintf("%T", v)},
		metrics.MetricLabel{Name: encodingLabel, Value: string(data.Encoding)},
		metrics.MetricLabel{Name: providerLabel, Value: string(data.Provider)},
	)
}

// deserializerLabels builds labels for a deserialized target. The type label is
// the schema type when present, otherwise the target's type.
func deserializerLabels(data serialization.SerializedData, target any) metrics.MetricLabels {
	typeName := string(data.SchemaType)
	if typeName == "" {
		typeName = fmt.Sprintf("%T", target)
	}
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: typeLabel, Value: typeName},
		metrics.MetricLabel{Name: encodingLabel, Value: string(data.Encoding)},
		metrics.MetricLabel{Name: providerLabel, Value: string(data.Provider)},
	)
}

func withError(labels metrics.MetricLabels, err error) metrics.MetricLabels {
	return labels.With(metrics.MetricLabel{Name: errorTypeLabel, Value: fmt.Sprintf("%T", err)})
}
