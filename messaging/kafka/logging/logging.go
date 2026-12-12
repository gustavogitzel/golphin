// Package logging provides Kafka-specific logging middlewares (partition
// lifecycle and node validation) through the framework's logging.Logger
// facade.
package logging

import (
	"context"
	"fmt"
	"strings"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/messaging"
	gkafka "github.com/gustavogitzel/golphin/messaging/kafka"
)

// LoggingKafkaMessageConsumerClientMiddleware logs partition assign/revoke and
// pause/resume events.
func LoggingKafkaMessageConsumerClientMiddleware(l logging.Logger) gkafka.KafkaMessageConsumerClientMiddleware {
	return gkafka.KafkaMessageConsumerClientMiddleware{
		AssignPartitions: func(workerID messaging.WorkerID, partitions []ckafka.TopicPartition, next gkafka.PartitionFunc) gkafka.PartitionFunc {
			return func() {
				next()
				l.Info("kafka partitions assigned", "workerId", workerID.String(), "partitions", formatPartitions(partitions))
			}
		},
		RevokePartitions: func(workerID messaging.WorkerID, partitions []ckafka.TopicPartition, next gkafka.PartitionFunc) gkafka.PartitionFunc {
			return func() {
				next()
				l.Info("kafka partitions revoked", "workerId", workerID.String(), "partitions", formatPartitions(partitions))
			}
		},
		ResumePartitions: func(workerID messaging.WorkerID, partitions []ckafka.TopicPartition, next gkafka.PartitionFunc) gkafka.PartitionFunc {
			return func() {
				next()
				l.Info("kafka partitions resumed", "workerId", workerID.String(), "partitions", formatPartitions(partitions))
			}
		},
		PausePartitions: func(workerID messaging.WorkerID, partitions []ckafka.TopicPartition, next gkafka.PartitionFunc) gkafka.PartitionFunc {
			return func() {
				next()
				l.Warn("kafka partitions paused", "workerId", workerID.String(), "partitions", formatPartitions(partitions))
			}
		},
	}
}

// LoggingKafkaNodeValidatorMiddleware logs node connectivity validation and its
// duration.
func LoggingKafkaNodeValidatorMiddleware(l logging.Logger) gkafka.KafkaNodeValidatorMiddleware {
	return func(node ckafka.Node, next gkafka.NodeValidateFunc) gkafka.NodeValidateFunc {
		return func(ctx context.Context) error {
			l.DebugContext(ctx, "validating kafka node", "node", node.String())

			start := time.Now()
			err := next(ctx)
			if err != nil {
				l.ErrorContext(ctx, "failed to validate kafka node", "node", node.String(), "error", err)
				return err
			}

			l.DebugContext(ctx, "kafka node validated", "node", node.String(), "duration", time.Since(start))
			return nil
		}
	}
}

func formatPartitions(partitions []ckafka.TopicPartition) string {
	parts := make([]string, 0, len(partitions))
	for _, p := range partitions {
		topic := "<nil>"
		if p.Topic != nil {
			topic = *p.Topic
		}
		parts = append(parts, fmt.Sprintf("%s-%d", topic, p.Partition))
	}
	return strings.Join(parts, ", ")
}
