package kafka

import (
	"context"
	"fmt"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/messaging"
)

func tp(topic string, partition int32, offset int64) ckafka.TopicPartition {
	t := topic
	return ckafka.TopicPartition{Topic: &t, Partition: partition, Offset: ckafka.Offset(offset)}
}

func testRef(topic string, partition int32, offset int64, polledOn time.Time) KafkaMessageReference {
	t := topic
	return KafkaMessageReference{
		id:             messaging.MessageID(fmt.Sprintf("%s:%d:%d", topic, partition, offset)),
		key:            messaging.MessageKey("k"),
		topicPartition: ckafka.TopicPartition{Topic: &t, Partition: partition, Offset: ckafka.Offset(offset)},
		offset:         offset,
		polledOn:       polledOn,
	}
}

// --- mock Consumer ---

type mockConsumer struct {
	subscribeFn   func([]string, ckafka.RebalanceCb) error
	unsubscribeFn func() error
	pollFn        func(int) ckafka.Event
	commitFn      func([]ckafka.TopicPartition) ([]ckafka.TopicPartition, error)
	pauseFn       func([]ckafka.TopicPartition) error
	resumeFn      func([]ckafka.TopicPartition) error
	committedFn   func([]ckafka.TopicPartition, int) ([]ckafka.TopicPartition, error)
	watermarkFn   func(string, int32, int) (int64, int64, error)
	assignmentFn  func() ([]ckafka.TopicPartition, error)
	closeFn       func() error
}

func (m *mockConsumer) SubscribeTopics(topics []string, cb ckafka.RebalanceCb) error {
	if m.subscribeFn != nil {
		return m.subscribeFn(topics, cb)
	}
	return nil
}
func (m *mockConsumer) Unsubscribe() error {
	if m.unsubscribeFn != nil {
		return m.unsubscribeFn()
	}
	return nil
}
func (m *mockConsumer) Poll(timeoutMs int) ckafka.Event {
	if m.pollFn != nil {
		return m.pollFn(timeoutMs)
	}
	return nil
}
func (m *mockConsumer) CommitOffsets(offsets []ckafka.TopicPartition) ([]ckafka.TopicPartition, error) {
	if m.commitFn != nil {
		return m.commitFn(offsets)
	}
	return offsets, nil
}
func (m *mockConsumer) Pause(partitions []ckafka.TopicPartition) error {
	if m.pauseFn != nil {
		return m.pauseFn(partitions)
	}
	return nil
}
func (m *mockConsumer) Resume(partitions []ckafka.TopicPartition) error {
	if m.resumeFn != nil {
		return m.resumeFn(partitions)
	}
	return nil
}
func (m *mockConsumer) Committed(partitions []ckafka.TopicPartition, timeoutMs int) ([]ckafka.TopicPartition, error) {
	if m.committedFn != nil {
		return m.committedFn(partitions, timeoutMs)
	}
	return nil, nil
}
func (m *mockConsumer) QueryWatermarkOffsets(topic string, partition int32, timeoutMs int) (low, high int64, err error) {
	if m.watermarkFn != nil {
		return m.watermarkFn(topic, partition, timeoutMs)
	}
	return 0, 0, nil
}
func (m *mockConsumer) Assignment() ([]ckafka.TopicPartition, error) {
	if m.assignmentFn != nil {
		return m.assignmentFn()
	}
	return nil, nil
}
func (m *mockConsumer) Close() error {
	if m.closeFn != nil {
		return m.closeFn()
	}
	return nil
}

// --- mock Admin ---

type mockAdmin struct {
	metadataFn      func(*string, bool, int) (*ckafka.Metadata, error)
	describeConfFn  func(context.Context, []ckafka.ConfigResource) ([]ckafka.ConfigResourceResult, error)
	describeClustFn func(context.Context) (ckafka.DescribeClusterResult, error)
	closeFn         func()
}

func (m *mockAdmin) GetMetadata(topic *string, allTopics bool, timeoutMs int) (*ckafka.Metadata, error) {
	if m.metadataFn != nil {
		return m.metadataFn(topic, allTopics, timeoutMs)
	}
	return &ckafka.Metadata{}, nil
}
func (m *mockAdmin) DescribeConfigs(ctx context.Context, resources []ckafka.ConfigResource, _ ...ckafka.DescribeConfigsAdminOption) ([]ckafka.ConfigResourceResult, error) {
	if m.describeConfFn != nil {
		return m.describeConfFn(ctx, resources)
	}
	return nil, nil
}
func (m *mockAdmin) DescribeCluster(ctx context.Context, _ ...ckafka.DescribeClusterAdminOption) (ckafka.DescribeClusterResult, error) {
	if m.describeClustFn != nil {
		return m.describeClustFn(ctx)
	}
	return ckafka.DescribeClusterResult{}, nil
}
func (m *mockAdmin) Close() {
	if m.closeFn != nil {
		m.closeFn()
	}
}
