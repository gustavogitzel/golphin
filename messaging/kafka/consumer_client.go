package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/messaging"
)

// KafkaMessageConsumerClient consumes from Kafka. It implements
// messaging.MessageConsumerClient.
type KafkaMessageConsumerClient struct {
	subscriber  messaging.MessageSubscriber
	workerID    messaging.WorkerID
	consumer    Consumer
	state       *KafkaMessageConsumerState
	middlewares []KafkaMessageConsumerClientMiddleware
	listener    *KafkaMessageConsumerRebalanceListener

	pausedMu sync.Mutex
	paused   map[partitionKey]struct{}

	aborted atomic.Bool
}

func newKafkaMessageConsumerClient(
	subscriber messaging.MessageSubscriber,
	workerID messaging.WorkerID,
	consumer Consumer,
	props map[string]string,
	middlewares []KafkaMessageConsumerClientMiddleware,
) *KafkaMessageConsumerClient {
	c := &KafkaMessageConsumerClient{
		subscriber:  subscriber,
		workerID:    workerID,
		consumer:    consumer,
		state:       NewKafkaMessageConsumerState(),
		middlewares: middlewares,
		paused:      make(map[partitionKey]struct{}),
	}
	c.listener = &KafkaMessageConsumerRebalanceListener{
		workerID:        workerID,
		consumer:        consumer,
		state:           c.state,
		middlewares:     middlewares,
		autoOffsetReset: autoOffsetReset(props),
		resumePaused:    c.resumePaused,
	}
	return c
}

func (c *KafkaMessageConsumerClient) Subscribe(ctx context.Context) error {
	return c.consumer.SubscribeTopics([]string{c.subscriber.Endpoint().String()}, c.listener.RebalanceCb())
}

func (c *KafkaMessageConsumerClient) Unsubscribe(ctx context.Context) error {
	err := c.consumer.Unsubscribe()
	c.state.Clear()
	return err
}

func (c *KafkaMessageConsumerClient) Abort(ctx context.Context) error {
	c.aborted.Store(true)
	return nil
}

func (c *KafkaMessageConsumerClient) HasExpired(ctx context.Context, ref messaging.MessageReference) (bool, error) {
	kref, ok := toKafkaMessageReference(ref)
	if !ok {
		return false, fmt.Errorf("invalid message reference type %T, expected KafkaMessageReference", ref)
	}
	return !c.state.IsValid(kref), nil
}

// Poll collects up to pollSize messages within pollTimeout.
// Note: the Java client's poll(Duration) returns a batch; confluent-kafka-go's
// Poll returns a single event, so we loop within the deadline.
func (c *KafkaMessageConsumerClient) Poll(ctx context.Context) ([]messaging.Message, error) {
	if c.aborted.Load() {
		return nil, nil
	}
	timeout := c.subscriber.PollTimeout().InitialDelay()
	deadline := time.Now().Add(timeout)
	pollSize := c.subscriber.PollSize()

	var messages []messaging.Message
poll:
	for len(messages) < pollSize && !c.aborted.Load() {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		switch ev := c.consumer.Poll(int(remaining.Milliseconds())).(type) {
		case *ckafka.Message:
			messages = append(messages, toMessage(ev, time.Now()))
		case ckafka.Error:
			if ev.IsFatal() {
				return nil, ev
			}
		case nil:
			break poll
		}
	}
	return messages, nil
}

// Commit commits the contiguous, valid references per partition.
func (c *KafkaMessageConsumerClient) Commit(ctx context.Context, refs []messaging.MessageReference) (messaging.MessageBatchResult, error) {
	kafkaRefs := make([]KafkaMessageReference, 0, len(refs))
	for _, ref := range refs {
		kref, ok := toKafkaMessageReference(ref)
		if !ok {
			return messaging.MessageBatchResult{}, fmt.Errorf("invalid message reference type %T, expected KafkaMessageReference", ref)
		}
		kafkaRefs = append(kafkaRefs, kref)
	}

	current, pending := c.state.Snapshot()
	commitData := toCommitDataByPartition(kafkaRefs, current, pending, c.state.IsValid)

	offsetsToCommit := make(map[partitionKey]int64)
	var readyToCommit []messaging.MessageReference
	pendingCommit := make(map[partitionKey][]KafkaMessageReference)
	for k, data := range commitData {
		if len(data.ReadyToCommit) > 0 {
			last := data.ReadyToCommit[len(data.ReadyToCommit)-1]
			offsetsToCommit[k] = last.offset + 1
			for _, r := range data.ReadyToCommit {
				readyToCommit = append(readyToCommit, r)
			}
		}
		pendingCommit[k] = data.PendingCommit
	}

	if len(offsetsToCommit) > 0 {
		tps := make([]ckafka.TopicPartition, 0, len(offsetsToCommit))
		for k, off := range offsetsToCommit {
			tps = append(tps, k.topicPartition(off))
		}
		if _, err := c.consumer.CommitOffsets(tps); err != nil {
			if isRetriableCommitError(err) {
				retryPending := make(map[partitionKey][]KafkaMessageReference, len(commitData))
				for k, data := range commitData {
					all := make([]KafkaMessageReference, 0, len(data.ReadyToCommit)+len(data.PendingCommit))
					all = append(all, data.ReadyToCommit...)
					all = append(all, data.PendingCommit...)
					retryPending[k] = dedupSorted(all)
				}
				c.state.AddPendingCommit(retryPending)
				return messaging.EmptyMessageBatchResult(), nil
			}
			failed := make([]messaging.MessageError, 0, len(readyToCommit))
			for _, r := range readyToCommit {
				failed = append(failed, messaging.MessageError{Ref: r, Err: err})
			}
			return messaging.MessageBatchResult{Failed: failed}, nil
		}
		c.state.AddCurrentOffsets(offsetsToCommit)
	}

	c.state.AddPendingCommit(pendingCommit)
	c.pauseAndResumePartitions(pendingCommit)
	return messaging.MessageBatchResult{Successful: readyToCommit}, nil
}

func (c *KafkaMessageConsumerClient) Close(ctx context.Context) error {
	return c.consumer.Close()
}

func toCommitDataByPartition(
	refs []KafkaMessageReference,
	current map[partitionKey]int64,
	pending map[partitionKey][]KafkaMessageReference,
	isValid func(KafkaMessageReference) bool,
) map[partitionKey]KafkaMessageCommitData {
	grouped := make(map[partitionKey][]KafkaMessageReference)
	for _, ref := range refs {
		k := keyOf(ref.topicPartition)
		grouped[k] = append(grouped[k], ref)
	}
	for k, pendingRefs := range pending {
		grouped[k] = append(grouped[k], pendingRefs...)
	}

	result := make(map[partitionKey]KafkaMessageCommitData, len(current))
	for k, currentOffset := range current {
		valid := make([]KafkaMessageReference, 0, len(grouped[k]))
		for _, ref := range grouped[k] {
			if isValid(ref) {
				valid = append(valid, ref)
			}
		}
		valid = dedupSorted(valid)

		data := EmptyKafkaMessageCommitData()
		for index, ref := range valid {
			if ref.offset == currentOffset+int64(index) {
				data = data.addReadyToCommit(ref)
			} else {
				data = data.addPendingCommit(ref)
			}
		}
		result[k] = data
	}
	return result
}

func isRetriableCommitError(err error) bool {
	var kerr ckafka.Error
	if errors.As(err, &kerr) {
		switch kerr.Code() {
		case ckafka.ErrRebalanceInProgress, ckafka.ErrIllegalGeneration, ckafka.ErrUnknownMemberID:
			return true
		}
	}
	return false
}

func (c *KafkaMessageConsumerClient) pauseAndResumePartitions(pendingCommit map[partitionKey][]KafkaMessageReference) {
	assigned, _ := c.consumer.Assignment()

	c.pausedMu.Lock()
	pausedPartitions := make([]ckafka.TopicPartition, 0, len(c.paused))
	for k := range c.paused {
		pausedPartitions = append(pausedPartitions, k.topicPartition(0))
	}
	c.pausedMu.Unlock()

	pausedKeys := make(map[partitionKey]struct{}, len(pausedPartitions))
	for _, tp := range pausedPartitions {
		pausedKeys[keyOf(tp)] = struct{}{}
	}
	var active []ckafka.TopicPartition
	for _, tp := range assigned {
		if _, isPaused := pausedKeys[keyOf(tp)]; !isPaused {
			active = append(active, tp)
		}
	}

	bufferSize := max(c.subscriber.BufferSize(), 1)
	partitions := max(len(assigned), 1)
	maxPendingCommit := 1
	if bufferSize > partitions {
		maxPendingCommit = bufferSize / partitions
	}

	var toResume []ckafka.TopicPartition
	for _, tp := range pausedPartitions {
		if len(pendingCommit[keyOf(tp)]) <= maxPendingCommit {
			toResume = append(toResume, tp)
		}
	}
	c.resumePartitions(toResume)

	var toPause []ckafka.TopicPartition
	for _, tp := range active {
		if len(pendingCommit[keyOf(tp)]) > maxPendingCommit {
			toPause = append(toPause, tp)
		}
	}
	c.pausePartitions(toPause)
}

func (c *KafkaMessageConsumerClient) resumePaused(partitions []ckafka.TopicPartition) {
	c.pausedMu.Lock()
	var toResume []ckafka.TopicPartition
	for _, tp := range partitions {
		if _, ok := c.paused[keyOf(tp)]; ok {
			toResume = append(toResume, tp)
		}
	}
	c.pausedMu.Unlock()
	c.resumePartitions(toResume)
}

func (c *KafkaMessageConsumerClient) resumePartitions(partitions []ckafka.TopicPartition) {
	if len(partitions) == 0 {
		return
	}
	execution := PartitionFunc(func() { _ = c.consumer.Resume(partitions) })
	for i := len(c.middlewares) - 1; i >= 0; i-- {
		if c.middlewares[i].ResumePartitions != nil {
			execution = c.middlewares[i].ResumePartitions(c.workerID, partitions, execution)
		}
	}
	execution()

	c.pausedMu.Lock()
	for _, tp := range partitions {
		delete(c.paused, keyOf(tp))
	}
	c.pausedMu.Unlock()
}

func (c *KafkaMessageConsumerClient) pausePartitions(partitions []ckafka.TopicPartition) {
	if len(partitions) == 0 {
		return
	}
	execution := PartitionFunc(func() { _ = c.consumer.Pause(partitions) })
	for i := len(c.middlewares) - 1; i >= 0; i-- {
		if c.middlewares[i].PausePartitions != nil {
			execution = c.middlewares[i].PausePartitions(c.workerID, partitions, execution)
		}
	}
	execution()

	c.pausedMu.Lock()
	for _, tp := range partitions {
		c.paused[keyOf(tp)] = struct{}{}
	}
	c.pausedMu.Unlock()
}
