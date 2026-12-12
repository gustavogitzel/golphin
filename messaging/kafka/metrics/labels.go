// Package metrics provides Kafka-specific metrics decorators (node validation
// and partition lifecycle) through the framework's metrics.Meter facade.
package metrics

import (
	"reflect"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/metrics"
)

const (
	nodeLabel      = "node"
	topicLabel     = "topic"
	errorTypeLabel = "errorType"
)

func nodeLabels(node ckafka.Node) metrics.MetricLabels {
	return metrics.NewMetricLabels(metrics.MetricLabel{Name: nodeLabel, Value: node.String()})
}

func nodeErrorLabels(node ckafka.Node, err error) metrics.MetricLabels {
	return nodeLabels(node).With(metrics.MetricLabel{Name: errorTypeLabel, Value: reflect.TypeOf(err).String()})
}

func topicLabels(topicName string) metrics.MetricLabels {
	return metrics.NewMetricLabels(metrics.MetricLabel{Name: topicLabel, Value: topicName})
}
