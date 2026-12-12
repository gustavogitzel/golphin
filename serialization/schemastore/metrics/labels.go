package metrics

import (
	"fmt"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
)

const (
	schemaIDLabel      = "schemaId"
	schemaVersionLabel = "schemaVersion"
	errorTypeLabel     = "errorType"
)

// schemaStoreLabels builds labels for a schema key: the schema id (encoding:
// provider:schemaType) and the version. It never fails, even when the key has
// no schema type.
func schemaStoreLabels(key serialization.SchemaKey) metrics.MetricLabels {
	id := schemastore.SchemaID{
		Encoding:   key.Encoding,
		Provider:   key.Provider,
		SchemaType: key.SchemaType,
	}
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: schemaIDLabel, Value: id.String()},
		metrics.MetricLabel{Name: schemaVersionLabel, Value: string(key.SchemaVersion)},
	)
}

func withError(labels metrics.MetricLabels, err error) metrics.MetricLabels {
	return labels.With(metrics.MetricLabel{Name: errorTypeLabel, Value: fmt.Sprintf("%T", err)})
}
