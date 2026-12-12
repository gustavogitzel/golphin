// Package metrics provides Redis decorators that report counters, timers and
// gauges through the framework's metrics.Meter facade.
package metrics

import (
	"reflect"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/mutex/redis"
)

const (
	redisAddressLabel = "redisAddress"
	redisCommandLabel = "redisCommand"
	errorTypeLabel    = "errorType"
)

// redisLabels builds the labels shared by every Redis command metric.
func redisLabels(address string, command redis.RedisCommand) metrics.MetricLabels {
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: redisAddressLabel, Value: address},
		metrics.MetricLabel{Name: redisCommandLabel, Value: string(command)},
	)
}

// redisErrorLabels adds the errorType label to the Redis command labels.
func redisErrorLabels(address string, command redis.RedisCommand, err error) metrics.MetricLabels {
	return redisLabels(address, command).With(metrics.MetricLabel{Name: errorTypeLabel, Value: reflect.TypeOf(err).String()})
}
