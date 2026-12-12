// Package metrics provides messaging middleware that reports counters, timers
// and gauges through the framework's metrics.Meter facade.
package metrics

import (
	"reflect"

	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	endpointLabel  = "endpoint"
	workerIDLabel  = "workerId"
	errorTypeLabel = "errorType"
)

func endpointValidatorLabels(endpoint messaging.Endpoint) metrics.MetricLabels {
	return metrics.NewMetricLabels(metrics.MetricLabel{Name: endpointLabel, Value: endpoint.String()})
}

func endpointValidatorErrorLabels(endpoint messaging.Endpoint, err error) metrics.MetricLabels {
	return endpointValidatorLabels(endpoint).With(metrics.MetricLabel{Name: errorTypeLabel, Value: reflect.TypeOf(err).String()})
}

func publisherLabels(endpoint messaging.Endpoint) metrics.MetricLabels {
	return metrics.NewMetricLabels(metrics.MetricLabel{Name: endpointLabel, Value: endpoint.String()})
}

func publisherErrorLabels(endpoint messaging.Endpoint, err error) metrics.MetricLabels {
	return publisherLabels(endpoint).With(metrics.MetricLabel{Name: errorTypeLabel, Value: reflect.TypeOf(err).String()})
}

// consumerLabels builds the subscriber-level labels (endpoint only). These are
// used by gauges that are shared across workers (open/running workers, totals).
func consumerLabels(subscriber messaging.MessageSubscriber) metrics.MetricLabels {
	return metrics.NewMetricLabels(metrics.MetricLabel{Name: endpointLabel, Value: subscriber.Endpoint().String()})
}

// consumerWorkerLabels builds the worker-level labels (endpoint + workerId).
func consumerWorkerLabels(subscriber messaging.MessageSubscriber, workerID messaging.WorkerID) metrics.MetricLabels {
	return consumerLabels(subscriber).With(metrics.MetricLabel{Name: workerIDLabel, Value: workerID.String()})
}

func consumerWorkerErrorLabels(subscriber messaging.MessageSubscriber, workerID messaging.WorkerID, err error) metrics.MetricLabels {
	return consumerWorkerLabels(subscriber, workerID).With(metrics.MetricLabel{Name: errorTypeLabel, Value: reflect.TypeOf(err).String()})
}
