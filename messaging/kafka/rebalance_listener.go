package kafka

import (
	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/messaging"
)

// defaultTimeoutMs bounds the rebalance offset lookups (committed + watermarks).
const defaultTimeoutMs = 5000

const autoOffsetResetConfig = "auto.offset.reset"

// KafkaMessageConsumerRebalanceListener resolves committed offsets on partition
// assignment and cleans state on revocation.
type KafkaMessageConsumerRebalanceListener struct {
	workerID        messaging.WorkerID
	consumer        Consumer
	state           *KafkaMessageConsumerState
	middlewares     []KafkaMessageConsumerClientMiddleware
	autoOffsetReset string
	resumePaused    func(partitions []ckafka.TopicPartition)
}

func autoOffsetReset(props map[string]string) string {
	if v, ok := props[autoOffsetResetConfig]; ok {
		return v
	}
	return "earliest"
}

// RebalanceCb returns the callback passed to SubscribeTopics.
func (l *KafkaMessageConsumerRebalanceListener) RebalanceCb() ckafka.RebalanceCb {
	return func(_ *ckafka.Consumer, ev ckafka.Event) error {
		switch e := ev.(type) {
		case ckafka.AssignedPartitions:
			l.onPartitionsAssigned(e.Partitions)
		case ckafka.RevokedPartitions:
			l.onPartitionsRevoked(e.Partitions)
		}
		return nil
	}
}

func (l *KafkaMessageConsumerRebalanceListener) onPartitionsAssigned(partitions []ckafka.TopicPartition) {
	execution := PartitionFunc(func() {
		committed := l.committedOffsets(partitions)
		uncommitted := l.uncommittedOffsets(partitions, committed)

		current := make(map[partitionKey]int64, len(partitions))
		for _, tp := range partitions {
			k := keyOf(tp)
			switch {
			case hasKey(uncommitted, k):
				current[k] = uncommitted[k]
			case hasKey(committed, k):
				current[k] = committed[k]
			default:
				current[k] = 0
			}
		}
		l.state.AssignPartitions(current)

		if len(uncommitted) > 0 {
			tps := make([]ckafka.TopicPartition, 0, len(uncommitted))
			for k, off := range uncommitted {
				tps = append(tps, k.topicPartition(off))
			}
			_, _ = l.consumer.CommitOffsets(tps)
		}
	})
	execution = l.foldAssign(partitions, execution)
	execution()
}

func (l *KafkaMessageConsumerRebalanceListener) onPartitionsRevoked(partitions []ckafka.TopicPartition) {
	execution := PartitionFunc(func() {
		keys := make(map[partitionKey]struct{}, len(partitions))
		for _, tp := range partitions {
			keys[keyOf(tp)] = struct{}{}
		}
		l.state.RevokePartitions(keys)
	})
	execution = l.foldRevoke(partitions, execution)
	execution()

	if l.resumePaused != nil {
		l.resumePaused(partitions)
	}
}

func (l *KafkaMessageConsumerRebalanceListener) foldAssign(partitions []ckafka.TopicPartition, execution PartitionFunc) PartitionFunc {
	for i := len(l.middlewares) - 1; i >= 0; i-- {
		if l.middlewares[i].AssignPartitions != nil {
			execution = l.middlewares[i].AssignPartitions(l.workerID, partitions, execution)
		}
	}
	return execution
}

func (l *KafkaMessageConsumerRebalanceListener) foldRevoke(partitions []ckafka.TopicPartition, execution PartitionFunc) PartitionFunc {
	for i := len(l.middlewares) - 1; i >= 0; i-- {
		if l.middlewares[i].RevokePartitions != nil {
			execution = l.middlewares[i].RevokePartitions(l.workerID, partitions, execution)
		}
	}
	return execution
}

// committedOffsets returns the committed offsets for the partitions. Partitions
// without a committed offset are absent.
func (l *KafkaMessageConsumerRebalanceListener) committedOffsets(partitions []ckafka.TopicPartition) map[partitionKey]int64 {
	offsets, err := l.consumer.Committed(partitions, defaultTimeoutMs)
	if err != nil {
		return map[partitionKey]int64{}
	}
	committed := make(map[partitionKey]int64, len(offsets))
	for _, tp := range offsets {
		if tp.Offset >= 0 {
			committed[keyOf(tp)] = int64(tp.Offset)
		}
	}
	return committed
}

// uncommittedOffsets returns the offsets to reset for partitions whose
// committed offset is missing or below the log start, honoring auto.offset.reset.
func (l *KafkaMessageConsumerRebalanceListener) uncommittedOffsets(partitions []ckafka.TopicPartition, committed map[partitionKey]int64) map[partitionKey]int64 {
	earliest := make(map[partitionKey]int64, len(partitions))
	for _, tp := range partitions {
		low, _, err := l.consumer.QueryWatermarkOffsets(topicString(tp), tp.Partition, defaultTimeoutMs)
		if err == nil {
			earliest[keyOf(tp)] = low
		}
	}

	var uncommittedKeys []partitionKey
	for _, tp := range partitions {
		k := keyOf(tp)
		committedOffset, isCommitted := committed[k]
		earliestOffset, hasEarliest := earliest[k]
		if !isCommitted || (hasEarliest && committedOffset < earliestOffset) {
			uncommittedKeys = append(uncommittedKeys, k)
		}
	}
	if len(uncommittedKeys) == 0 {
		return nil
	}

	switch l.autoOffsetReset {
	case "earliest":
		out := make(map[partitionKey]int64, len(uncommittedKeys))
		for _, k := range uncommittedKeys {
			out[k] = earliest[k]
		}
		return out
	case "latest":
		out := make(map[partitionKey]int64, len(uncommittedKeys))
		for _, k := range uncommittedKeys {
			topic, partition := k.topic, k.partition
			_, high, err := l.consumer.QueryWatermarkOffsets(topic, partition, defaultTimeoutMs)
			if err == nil {
				out[k] = high
			}
		}
		return out
	default:
		return nil
	}
}

func hasKey(m map[partitionKey]int64, k partitionKey) bool {
	_, ok := m[k]
	return ok
}
