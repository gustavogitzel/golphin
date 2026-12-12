package kafka

import (
	"context"
	"testing"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/backoff"
	"github.com/gustavogitzel/golphin/messaging"
)

type stubSubscriber struct {
	endpoint    messaging.Endpoint
	bufferSize  int
	pollSize    int
	maxConc     int
	pollTimeout backoff.Backoff
}

func (s *stubSubscriber) ID() messaging.MessageSubscriberID { return "sub" }
func (s *stubSubscriber) Endpoint() messaging.Endpoint      { return s.endpoint }
func (s *stubSubscriber) Workers() int                      { return 1 }
func (s *stubSubscriber) StopTimeout() backoff.Backoff      { return nil }
func (s *stubSubscriber) ProcessTimeout() backoff.Backoff   { return nil }
func (s *stubSubscriber) PollTimeout() backoff.Backoff      { return s.pollTimeout }
func (s *stubSubscriber) PollSize() int                     { return s.pollSize }
func (s *stubSubscriber) BufferSize() int                   { return s.bufferSize }
func (s *stubSubscriber) MaxConcurrency() int               { return s.maxConc }
func (s *stubSubscriber) CommitInterval() backoff.Backoff   { return backoff.Fixed(time.Millisecond) }
func (s *stubSubscriber) IgnoreOrdering() bool              { return false }
func (s *stubSubscriber) Handler() messaging.MessageConsumerHandler {
	return nil
}
func (s *stubSubscriber) ErrorHandlerRegistry() messaging.MessageErrorHandlerRegistry {
	return nil
}
func (s *stubSubscriber) ClientFactory() messaging.MessageConsumerClientFactory { return nil }
func (s *stubSubscriber) MessageMiddlewares() []messaging.MessageMiddleware     { return nil }
func (s *stubSubscriber) SubscriberMiddlewares() []messaging.SubscriberMiddleware {
	return nil
}

func newStubSubscriber() *stubSubscriber {
	return &stubSubscriber{
		endpoint:    "orders",
		bufferSize:  10,
		pollSize:    10,
		maxConc:     1,
		pollTimeout: backoff.Fixed(time.Millisecond),
	}
}

func TestConsumerCommitContiguous(t *testing.T) {
	var committed []ckafka.TopicPartition
	consumer := &mockConsumer{
		commitFn: func(offsets []ckafka.TopicPartition) ([]ckafka.TopicPartition, error) {
			committed = offsets
			return offsets, nil
		},
		assignmentFn: func() ([]ckafka.TopicPartition, error) {
			return []ckafka.TopicPartition{tp("orders", 0, 0)}, nil
		},
	}
	client := newKafkaMessageConsumerClient(newStubSubscriber(), "w1", consumer, nil, nil)
	client.state.AssignPartitions(map[partitionKey]int64{keyOf(tp("orders", 0, 0)): 5})

	now := time.Now()
	refs := []messaging.MessageReference{
		testRef("orders", 0, 5, now.Add(time.Second)),
		testRef("orders", 0, 6, now.Add(time.Second)),
	}
	result, err := client.Commit(context.Background(), refs)
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if len(result.Successful) != 2 {
		t.Fatalf("successful = %d, want 2", len(result.Successful))
	}
	if len(committed) != 1 || int64(committed[0].Offset) != 7 {
		t.Fatalf("committed = %v, want [{orders 0 7}]", committed)
	}
}

func TestConsumerCommitRetriableError(t *testing.T) {
	consumer := &mockConsumer{
		commitFn: func([]ckafka.TopicPartition) ([]ckafka.TopicPartition, error) {
			return nil, ckafka.NewError(ckafka.ErrRebalanceInProgress, "rebalance", false)
		},
		assignmentFn: func() ([]ckafka.TopicPartition, error) {
			return []ckafka.TopicPartition{tp("orders", 0, 0)}, nil
		},
	}
	client := newKafkaMessageConsumerClient(newStubSubscriber(), "w1", consumer, nil, nil)
	client.state.AssignPartitions(map[partitionKey]int64{keyOf(tp("orders", 0, 0)): 5})

	now := time.Now()
	refs := []messaging.MessageReference{
		testRef("orders", 0, 5, now.Add(time.Second)),
	}
	result, err := client.Commit(context.Background(), refs)
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if len(result.Successful) != 0 || len(result.Failed) != 0 {
		t.Fatalf("result = %+v, want empty (retriable)", result)
	}
}

func TestConsumerHasExpired(t *testing.T) {
	client := newKafkaMessageConsumerClient(newStubSubscriber(), "w1", &mockConsumer{}, nil, nil)
	client.state.AssignPartitions(map[partitionKey]int64{keyOf(tp("orders", 0, 0)): 5})

	now := time.Now()
	expired, err := client.HasExpired(context.Background(), testRef("orders", 0, 4, now.Add(time.Second)))
	if err != nil {
		t.Fatalf("hasExpired: %v", err)
	}
	if !expired {
		t.Fatal("ref below current offset should be expired")
	}

	valid, err := client.HasExpired(context.Background(), testRef("orders", 0, 6, now.Add(time.Second)))
	if err != nil {
		t.Fatalf("hasExpired: %v", err)
	}
	if valid {
		t.Fatal("valid ref should not be expired")
	}
}

func TestConsumerPoll(t *testing.T) {
	count := 0
	consumer := &mockConsumer{
		pollFn: func(_ int) ckafka.Event {
			count++
			if count == 1 {
				return &ckafka.Message{
					TopicPartition: tp("orders", 0, 5),
					Key:            []byte("k"),
					Value:          []byte("v"),
					Timestamp:      time.Now(),
				}
			}
			return nil
		},
	}
	client := newKafkaMessageConsumerClient(newStubSubscriber(), "w1", consumer, nil, nil)

	msgs, err := client.Poll(context.Background())
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("messages = %d, want 1", len(msgs))
	}
	if _, ok := msgs[0].Ref.(KafkaMessageReference); !ok {
		t.Fatalf("ref type = %T, want KafkaMessageReference", msgs[0].Ref)
	}
}
