package metrics

import (
	"context"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	gkafka "github.com/gustavogitzel/golphin/messaging/kafka"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	nodeValidateTotalCounter      = "golphin.messaging.kafka.node.validate.total.counter"
	nodeValidateSuccessfulCounter = "golphin.messaging.kafka.node.validate.successful.counter"
	nodeValidateFailedCounter     = "golphin.messaging.kafka.node.validate.failed.counter"
	nodeValidateTotalTimer        = "golphin.messaging.kafka.node.validate.total.timer"
)

// CountingKafkaNodeValidatorMiddleware counts successful, failed and total node
// validations.
func CountingKafkaNodeValidatorMiddleware(meter metrics.Meter) gkafka.KafkaNodeValidatorMiddleware {
	return func(node ckafka.Node, next gkafka.NodeValidateFunc) gkafka.NodeValidateFunc {
		return func(ctx context.Context) error {
			labels := nodeLabels(node)

			err := next(ctx)

			meter.Counter(nodeValidateTotalCounter, "Total node validation counter", labels).Inc()
			if err != nil {
				meter.Counter(nodeValidateFailedCounter, "Failed node validation counter", nodeErrorLabels(node, err)).Inc()
			} else {
				meter.Counter(nodeValidateSuccessfulCounter, "Successful node validation counter", labels).Inc()
			}
			return err
		}
	}
}

// TimingKafkaNodeValidatorMiddleware records the node validation duration.
func TimingKafkaNodeValidatorMiddleware(meter metrics.Meter) gkafka.KafkaNodeValidatorMiddleware {
	return func(node ckafka.Node, next gkafka.NodeValidateFunc) gkafka.NodeValidateFunc {
		return func(ctx context.Context) error {
			labels := nodeLabels(node)

			start := time.Now()
			defer func() {
				meter.Timer(nodeValidateTotalTimer, "Total node validation timer", labels).Record(time.Since(start))
			}()
			return next(ctx)
		}
	}
}
