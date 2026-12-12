package metrics

import (
	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/messaging"
	gkafka "github.com/gustavogitzel/golphin/messaging/kafka"
	"github.com/gustavogitzel/golphin/metrics"
)

const (
	partitionsAssignedCounter = "golphin.messaging.kafka.topic.partitions.assigned.counter"
	partitionsRevokedCounter  = "golphin.messaging.kafka.topic.partitions.revoked.counter"
	partitionsPausedCounter   = "golphin.messaging.kafka.topic.partitions.paused.counter"
	partitionsResumedCounter  = "golphin.messaging.kafka.topic.partitions.resumed.counter"
	partitionsAssignedGauge   = "golphin.messaging.kafka.topic.partitions.assigned.gauge"
	partitionsPausedGauge     = "golphin.messaging.kafka.topic.partitions.paused.gauge"
)

// CountingKafkaMessageConsumerClientMiddleware counts assigned/revoked and
// paused/resumed partitions.
func CountingKafkaMessageConsumerClientMiddleware(meter metrics.Meter) gkafka.KafkaMessageConsumerClientMiddleware {
	return gkafka.KafkaMessageConsumerClientMiddleware{
		AssignPartitions: func(_ messaging.WorkerID, partitions []ckafka.TopicPartition, next gkafka.PartitionFunc) gkafka.PartitionFunc {
			return func() {
				next()
				for _, p := range partitions {
					meter.Counter(partitionsAssignedCounter, "Total assigned topic partitions counter", topicLabels(topicOf(p))).Inc()
				}
			}
		},
		RevokePartitions: func(_ messaging.WorkerID, partitions []ckafka.TopicPartition, next gkafka.PartitionFunc) gkafka.PartitionFunc {
			return func() {
				next()
				for _, p := range partitions {
					meter.Counter(partitionsRevokedCounter, "Total revoked topic partitions counter", topicLabels(topicOf(p))).Inc()
				}
			}
		},
		ResumePartitions: func(_ messaging.WorkerID, partitions []ckafka.TopicPartition, next gkafka.PartitionFunc) gkafka.PartitionFunc {
			return func() {
				next()
				for _, p := range partitions {
					meter.Counter(partitionsResumedCounter, "Total resumed topic partitions counter", topicLabels(topicOf(p))).Inc()
				}
			}
		},
		PausePartitions: func(_ messaging.WorkerID, partitions []ckafka.TopicPartition, next gkafka.PartitionFunc) gkafka.PartitionFunc {
			return func() {
				next()
				for _, p := range partitions {
					meter.Counter(partitionsPausedCounter, "Total paused topic partitions counter", topicLabels(topicOf(p))).Inc()
				}
			}
		},
	}
}

// GaugingKafkaMessageConsumerClientMiddleware reports assigned and paused
// partition counts.
func GaugingKafkaMessageConsumerClientMiddleware(meter metrics.Meter) gkafka.KafkaMessageConsumerClientMiddleware {
	return gkafka.KafkaMessageConsumerClientMiddleware{
		AssignPartitions: func(_ messaging.WorkerID, partitions []ckafka.TopicPartition, next gkafka.PartitionFunc) gkafka.PartitionFunc {
			return func() {
				next()
				for _, p := range partitions {
					meter.Gauge(partitionsAssignedGauge, "Total assigned topic partitions gauge", topicLabels(topicOf(p))).Inc()
				}
			}
		},
		RevokePartitions: func(_ messaging.WorkerID, partitions []ckafka.TopicPartition, next gkafka.PartitionFunc) gkafka.PartitionFunc {
			return func() {
				next()
				for _, p := range partitions {
					meter.Gauge(partitionsAssignedGauge, "Total assigned topic partitions gauge", topicLabels(topicOf(p))).Dec()
				}
			}
		},
		ResumePartitions: func(_ messaging.WorkerID, partitions []ckafka.TopicPartition, next gkafka.PartitionFunc) gkafka.PartitionFunc {
			return func() {
				next()
				for _, p := range partitions {
					meter.Gauge(partitionsPausedGauge, "Total paused topic partitions gauge", topicLabels(topicOf(p))).Dec()
				}
			}
		},
		PausePartitions: func(_ messaging.WorkerID, partitions []ckafka.TopicPartition, next gkafka.PartitionFunc) gkafka.PartitionFunc {
			return func() {
				next()
				for _, p := range partitions {
					meter.Gauge(partitionsPausedGauge, "Total paused topic partitions gauge", topicLabels(topicOf(p))).Inc()
				}
			}
		},
	}
}

func topicOf(p ckafka.TopicPartition) string {
	if p.Topic == nil {
		return ""
	}
	return *p.Topic
}
