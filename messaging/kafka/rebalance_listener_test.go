package kafka

import (
	"testing"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func TestUncommittedOffsetsNoCommitted(t *testing.T) {
	consumer := &mockConsumer{
		watermarkFn: func(_ string, _ int32, _ int) (int64, int64, error) { return 100, 200, nil },
	}
	l := &KafkaMessageConsumerRebalanceListener{consumer: consumer, autoOffsetReset: "earliest"}

	partitions := []ckafka.TopicPartition{tp("orders", 0, 0)}
	got := l.uncommittedOffsets(partitions, map[partitionKey]int64{})

	if got[keyOf(tp("orders", 0, 0))] != 100 {
		t.Fatalf("uncommitted = %v, want offset 100 (earliest)", got)
	}
}

func TestUncommittedOffsetsBelowEarliest(t *testing.T) {
	consumer := &mockConsumer{
		watermarkFn: func(_ string, _ int32, _ int) (int64, int64, error) { return 100, 200, nil },
	}
	l := &KafkaMessageConsumerRebalanceListener{consumer: consumer, autoOffsetReset: "earliest"}

	partitions := []ckafka.TopicPartition{tp("orders", 0, 0)}
	committed := map[partitionKey]int64{keyOf(tp("orders", 0, 0)): 50} // below log start
	got := l.uncommittedOffsets(partitions, committed)

	if got[keyOf(tp("orders", 0, 0))] != 100 {
		t.Fatalf("uncommitted = %v, want offset 100 (reset)", got)
	}
}

func TestUncommittedOffsetsCommittedValid(t *testing.T) {
	consumer := &mockConsumer{
		watermarkFn: func(_ string, _ int32, _ int) (int64, int64, error) { return 100, 200, nil },
	}
	l := &KafkaMessageConsumerRebalanceListener{consumer: consumer, autoOffsetReset: "earliest"}

	partitions := []ckafka.TopicPartition{tp("orders", 0, 0)}
	committed := map[partitionKey]int64{keyOf(tp("orders", 0, 0)): 150} // >= earliest
	got := l.uncommittedOffsets(partitions, committed)

	if got != nil {
		t.Fatalf("uncommitted = %v, want nil", got)
	}
}

func TestUncommittedOffsetsLatest(t *testing.T) {
	consumer := &mockConsumer{
		watermarkFn: func(_ string, _ int32, _ int) (int64, int64, error) { return 100, 200, nil },
	}
	l := &KafkaMessageConsumerRebalanceListener{consumer: consumer, autoOffsetReset: "latest"}

	partitions := []ckafka.TopicPartition{tp("orders", 0, 0)}
	got := l.uncommittedOffsets(partitions, map[partitionKey]int64{})

	if got[keyOf(tp("orders", 0, 0))] != 200 {
		t.Fatalf("uncommitted = %v, want offset 200 (latest)", got)
	}
}

func TestUncommittedOffsetsNone(t *testing.T) {
	consumer := &mockConsumer{}
	l := &KafkaMessageConsumerRebalanceListener{consumer: consumer, autoOffsetReset: "none"}

	partitions := []ckafka.TopicPartition{tp("orders", 0, 0)}
	got := l.uncommittedOffsets(partitions, map[partitionKey]int64{})

	if got != nil {
		t.Fatalf("uncommitted = %v, want nil for auto.offset.reset=none", got)
	}
}

func TestOnPartitionsAssigned(t *testing.T) {
	var committedOffsets []ckafka.TopicPartition
	consumer := &mockConsumer{
		committedFn: func(_ []ckafka.TopicPartition, _ int) ([]ckafka.TopicPartition, error) {
			return nil, nil // no committed offsets
		},
		watermarkFn: func(_ string, _ int32, _ int) (int64, int64, error) { return 10, 100, nil },
		commitFn: func(offsets []ckafka.TopicPartition) ([]ckafka.TopicPartition, error) {
			committedOffsets = offsets
			return offsets, nil
		},
	}
	state := NewKafkaMessageConsumerState()
	l := &KafkaMessageConsumerRebalanceListener{
		workerID:        "w1",
		consumer:        consumer,
		state:           state,
		autoOffsetReset: "earliest",
	}

	l.onPartitionsAssigned([]ckafka.TopicPartition{tp("orders", 0, 0)})

	if len(committedOffsets) != 1 || int64(committedOffsets[0].Offset) != 10 {
		t.Fatalf("committed offsets = %v, want [{orders 0 10}]", committedOffsets)
	}
	if !state.IsValid(testRef("orders", 0, 10, time.Now())) {
		t.Fatal("assigned state should be valid at offset 10")
	}
}
