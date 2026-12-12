// Package kafka provides the concrete Kafka client adapters for the messaging
// core: a publisher client, a consumer client (+ factory) and an endpoint
// validator, all backed by confluent-kafka-go (librdkafka).
package kafka

import (
	"context"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// Producer is the minimal Kafka producer surface the framework uses. It is
// introduced so decorators (e.g. metrics) can wrap the underlying producer.
// *ckafka.Producer satisfies it.
type Producer interface {
	Produce(msg *ckafka.Message, deliveryChan chan ckafka.Event) error
	Flush(timeoutMs int) int
	Close()
}

// Consumer is the minimal Kafka consumer surface the framework uses.
// *ckafka.Consumer satisfies it.
type Consumer interface {
	SubscribeTopics(topics []string, cb ckafka.RebalanceCb) error
	Unsubscribe() error
	Poll(timeoutMs int) ckafka.Event
	CommitOffsets(offsets []ckafka.TopicPartition) ([]ckafka.TopicPartition, error)
	Pause(partitions []ckafka.TopicPartition) error
	Resume(partitions []ckafka.TopicPartition) error
	Committed(partitions []ckafka.TopicPartition, timeoutMs int) ([]ckafka.TopicPartition, error)
	QueryWatermarkOffsets(topic string, partition int32, timeoutMs int) (low, high int64, err error)
	Assignment() ([]ckafka.TopicPartition, error)
	Close() error
}

// Admin is the minimal Kafka admin surface the framework uses. *ckafka.AdminClient
// satisfies it.
type Admin interface {
	GetMetadata(topic *string, allTopics bool, timeoutMs int) (*ckafka.Metadata, error)
	DescribeConfigs(ctx context.Context, resources []ckafka.ConfigResource, options ...ckafka.DescribeConfigsAdminOption) ([]ckafka.ConfigResourceResult, error)
	DescribeCluster(ctx context.Context, options ...ckafka.DescribeClusterAdminOption) (ckafka.DescribeClusterResult, error)
	Close()
}
