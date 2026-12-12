// Package metrics provides event store middlewares that report counters and
// timers through the framework's metrics.Meter facade.
package metrics

import (
	"reflect"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	eventStoreLabel    = "eventStore"
	aggregateTypeLabel = "aggregateType"
	errorTypeLabel     = "errorType"
)

// AggregateRegistry is the minimal registry the metrics middleware consumes to
// resolve an aggregate id back to its aggregate name.
type AggregateRegistry interface {
	FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error)
}

// eventStreamLabels builds the labels shared by every event store metric.
// The per-event "event" label is not ported: the event store
// middleware is type-erased and cannot observe individual event types.
func eventStreamLabels(id eventstore.EventStoreID, aggregateID golphin.AggregateID, registry AggregateRegistry) metrics.MetricLabels {
	name := reflect.TypeOf(aggregateID).String()
	if m, err := registry.FindByAggregateID(aggregateID); err == nil {
		name = m.Name
	}
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: eventStoreLabel, Value: id.String()},
		metrics.MetricLabel{Name: aggregateTypeLabel, Value: name},
	)
}

// eventStreamErrorLabels adds the errorType label to the stream labels.
func eventStreamErrorLabels(id eventstore.EventStoreID, aggregateID golphin.AggregateID, registry AggregateRegistry, err error) metrics.MetricLabels {
	return eventStreamLabels(id, aggregateID, registry).With(metrics.MetricLabel{Name: errorTypeLabel, Value: reflect.TypeOf(err).String()})
}
