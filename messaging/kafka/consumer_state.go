package kafka

import (
	"sync"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// partitionKey is a comparable identity for a topic partition. ckafka.TopicPartition
// is not safely comparable (it holds an error interface), so we key by
// (topic, partition).
type partitionKey struct {
	topic     string
	partition int32
}

func keyOf(tp ckafka.TopicPartition) partitionKey {
	return partitionKey{topic: topicString(tp), partition: tp.Partition}
}

func (k partitionKey) topicPartition(offset int64) ckafka.TopicPartition {
	topic := k.topic
	return ckafka.TopicPartition{Topic: &topic, Partition: k.partition, Offset: ckafka.Offset(offset)}
}

// KafkaMessageConsumerState tracks the assigned partitions, their current
// (committed) offsets and the pending commit references. It is guarded by a
// mutex because it is accessed from the rebalance callback goroutine as well as
// the poll/commit/processing goroutines.
type KafkaMessageConsumerState struct {
	mu             sync.Mutex
	assignedOn     map[partitionKey]time.Time
	currentOffsets map[partitionKey]int64
	pendingCommit  map[partitionKey][]KafkaMessageReference
}

// NewKafkaMessageConsumerState returns an empty state.
func NewKafkaMessageConsumerState() *KafkaMessageConsumerState {
	return &KafkaMessageConsumerState{
		assignedOn:     make(map[partitionKey]time.Time),
		currentOffsets: make(map[partitionKey]int64),
		pendingCommit:  make(map[partitionKey][]KafkaMessageReference),
	}
}

// AssignPartitions records the given partitions as assigned with their current
// offsets.
func (s *KafkaMessageConsumerState) AssignPartitions(currentOffsets map[partitionKey]int64) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, off := range currentOffsets {
		s.currentOffsets[k] = off
		if _, ok := s.pendingCommit[k]; !ok {
			s.pendingCommit[k] = nil
		}
		s.assignedOn[k] = now
	}
}

// RevokePartitions removes the given partitions from the state.
func (s *KafkaMessageConsumerState) RevokePartitions(partitions map[partitionKey]struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k := range partitions {
		delete(s.currentOffsets, k)
		delete(s.pendingCommit, k)
		delete(s.assignedOn, k)
	}
}

// Clear resets the state (called on unsubscribe).
func (s *KafkaMessageConsumerState) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.assignedOn = make(map[partitionKey]time.Time)
	s.currentOffsets = make(map[partitionKey]int64)
	s.pendingCommit = make(map[partitionKey][]KafkaMessageReference)
}

// AddCurrentOffsets merges the given committed offsets into the state.
func (s *KafkaMessageConsumerState) AddCurrentOffsets(currentOffsets map[partitionKey]int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, off := range currentOffsets {
		s.currentOffsets[k] = off
	}
}

// AddPendingCommit replaces the pending commit refs for each partition.
func (s *KafkaMessageConsumerState) AddPendingCommit(pendingCommit map[partitionKey][]KafkaMessageReference) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, refs := range pendingCommit {
		s.pendingCommit[k] = dedupSorted(refs)
	}
}

// IsValid reports whether ref belongs to an assigned partition, is at or after
// the current committed offset, and was polled after the partition was
// assigned.
func (s *KafkaMessageConsumerState) IsValid(ref KafkaMessageReference) bool {
	k := keyOf(ref.topicPartition)
	s.mu.Lock()
	defer s.mu.Unlock()
	partAssignedOn, ok := s.assignedOn[k]
	if !ok {
		return false
	}
	currentOffset, ok := s.currentOffsets[k]
	if !ok {
		return false
	}
	return ref.offset >= currentOffset && !ref.polledOn.Before(partAssignedOn)
}

// Snapshot returns a consistent copy of the current offsets and pending commits.
func (s *KafkaMessageConsumerState) Snapshot() (current map[partitionKey]int64, pending map[partitionKey][]KafkaMessageReference) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current = make(map[partitionKey]int64, len(s.currentOffsets))
	for k, v := range s.currentOffsets {
		current[k] = v
	}
	pending = make(map[partitionKey][]KafkaMessageReference, len(s.pendingCommit))
	for k, refs := range s.pendingCommit {
		pending[k] = append([]KafkaMessageReference(nil), refs...)
	}
	return current, pending
}

// dedupSorted dedups (by topic, partition, offset) and sorts the references.
func dedupSorted(refs []KafkaMessageReference) []KafkaMessageReference {
	if len(refs) <= 1 {
		return refs
	}
	sortRefs(refs)
	out := refs[:1]
	for _, r := range refs[1:] {
		last := out[len(out)-1]
		if last.topicPartition.Partition != r.topicPartition.Partition ||
			topicString(last.topicPartition) != topicString(r.topicPartition) ||
			last.offset != r.offset {
			out = append(out, r)
		}
	}
	return out
}

func sortRefs(refs []KafkaMessageReference) {
	for i := 1; i < len(refs); i++ {
		for j := i; j > 0 && refs[j].Less(refs[j-1]); j-- {
			refs[j], refs[j-1] = refs[j-1], refs[j]
		}
	}
}
